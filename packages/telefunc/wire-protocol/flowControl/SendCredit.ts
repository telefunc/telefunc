export { SendCredit }

import type { CreditOwner } from './credit.js'
import { macrotaskYield } from './macrotaskYield.js'
import type { SelfTime } from './SelfTime.js'
import {
  CREDIT_MSG_WINDOW_INITIAL,
  CREDIT_WINDOW_INITIAL_BYTES,
  CREDIT_WINDOW_MAX_BYTES,
  FC_SELF_UTIL_THRESHOLD,
} from '../constants.js'
import { Fifo } from '../../utils/Fifo.js'

type SendCreditOptions = {
  owner: CreditOwner
  selfTime: SelfTime
  /** A page's: Chromium takes what a page queued on a socket only between tasks, so its sender yields past this. */
  yieldBytes?: number
}

/** What a channel may send: the byte and message limits its peer granted, as cumulative limits, as QUIC's MAX_DATA. */
class SendCredit {
  private readonly owner: CreditOwner
  private readonly selfTime: SelfTime
  // What this side has sent, and the peer's limits.
  private sentBytes = 0
  private sentMessages = 0
  private limitBytes: number = CREDIT_WINDOW_INITIAL_BYTES
  private limitMessages: number = CREDIT_MSG_WINDOW_INITIAL
  /** A `WINDOW` raised the byte limit past the one this side assumed the peer starts with. */
  private limitRaised = false
  /** Senders waiting on credit, oldest first, from the first that waited on. */
  private waiters: Fifo<{ resolve: () => void; reject: (err: Error) => void }> | null = null
  /** A waiter was handed the credit and no send was counted since. */
  private released = false
  private releases = 0
  /** Bytes sent since this side's sender last yielded or waited. */
  private unyieldedBytes = 0
  private readonly yieldBytes: number
  /** Set once it shut down, with the error its waiters get, if any. */
  private shutDown: { error: Error | undefined } | null = null
  /** Since it last answered a `BDP_PING`, the least its wire held as credit ran out; 0: unknown, `Infinity`: none. */
  private leastBacklog = Infinity

  constructor({ owner, selfTime, yieldBytes }: SendCreditOptions) {
    this.owner = owner
    this.selfTime = selfTime
    this.yieldBytes = yieldBytes ?? Infinity
    macrotaskYield.assertSupported()
  }

  /** Keeps what it lets be in flight within what the server's `maxMemory` allows. */
  capWindow(peerWindow: number): void {
    if (!this.limitRaised) this.limitBytes = Math.min(CREDIT_WINDOW_INITIAL_BYTES, CREDIT_WINDOW_MAX_BYTES, peerWindow)
  }

  /** Counts a frame of `bytes` against credit; a Promise where the sender waits for credit or yields. The frame already
   *  went (`sendSequenced`): awaiting the Promise throttles the sender's next send, not awaiting it bypasses credit. */
  decrement(bytes: number): void | Promise<void> {
    this.count(bytes)
    this.released = false
    if (this.isOutOfCredit()) return this.waitForCredit()
    if (this.waiters !== null && this.waiters.length > 0) {
      this.releaseOne()
      return this.waitForCredit()
    }
    this.unyieldedBytes += bytes
    if (this.selfTime.utilisation() > FC_SELF_UTIL_THRESHOLD || this.unyieldedBytes >= this.yieldBytes) {
      this.unyieldedBytes = 0
      return macrotaskYield.yield()
    }
  }

  /** Counts a frame of `bytes` that went and that nothing waits on: a lossy send, which its sender holds back while the
   *  peer granted no more, or a broadcast's reply to a private message, which no sender waits on. */
  count(bytes: number): void {
    this.sentBytes += bytes
    this.sentMessages += 1
  }

  /** Takes back `messages` frames of `bytes` that were counted and never reached the peer. */
  refund(bytes: number, messages: number): void {
    this.sentMessages -= messages
    this.adjustBytes(-bytes)
  }

  /** Adjusts byte credit without changing the message count. */
  adjustBytes(delta: number): void {
    this.sentBytes += delta
    this.tryWakeCreditWaiters()
  }

  /** A limit that doesn't raise the current one is stale, and ignored, as in QUIC. */
  onPeerByteWindow(limit: number): void {
    const raise = (limit - this.limitBytes) | 0
    if (raise <= 0) return
    this.noteBacklog()
    this.limitBytes += raise
    this.limitRaised = true
    this.tryWakeCreditWaiters()
  }

  onPeerMessageWindow(limit: number): void {
    const raise = (limit - this.limitMessages) | 0
    if (raise <= 0) return
    this.noteBacklog()
    this.limitMessages += raise
    this.tryWakeCreditWaiters()
  }

  /** Answers a `BDP_PING` with the least its wire held whenever its credit ran out since the last. */
  onPing(): number {
    this.noteBacklog()
    const backlog = this.leastBacklog
    this.leastBacklog = Infinity
    return backlog
  }

  shutdown(err?: Error): void {
    this.shutDown = { error: err }
    this.tryWakeCreditWaiters()
  }

  private noteBacklog(): void {
    if (this.leastBacklog === 0 || !this.isOutOfCredit()) return
    this.leastBacklog = Math.min(this.leastBacklog, this.owner.backlogBytes() ?? 0)
  }

  /** Whether credit is left once a frame of `bytes` is counted. */
  leavesCredit(bytes: number): boolean {
    return this.limitBytes - this.sentBytes > bytes && this.limitMessages - this.sentMessages > 1
  }

  /** The peer granted no more: of bytes, or of messages. */
  isOutOfCredit(): boolean {
    return this.limitBytes - this.sentBytes <= 0 || this.limitMessages - this.sentMessages <= 0
  }

  private tryWakeCreditWaiters(): void {
    const waiters = this.waiters
    if (waiters === null) return
    const { shutDown } = this
    if (shutDown !== null) {
      for (let waiter = waiters.shift(); waiter; waiter = waiters.shift()) {
        if (shutDown.error) waiter.reject(shutDown.error)
        else waiter.resolve()
      }
      return
    }
    if (this.released || this.isOutOfCredit()) return
    this.releaseOne()
  }

  /** The oldest waiter's turn. One that hasn't sent by the next macrotask, as one that is done sending, passes it on. */
  private releaseOne(): void {
    const waiters = this.waiters
    if (waiters === null) return
    const waiter = waiters.shift()
    if (!waiter) return
    this.released = true
    const release = ++this.releases
    waiter.resolve()
    if (waiters.length === 0) return
    void this.passTurnOn(release)
  }

  private async passTurnOn(release: number): Promise<void> {
    await macrotaskYield.yield()
    if (!this.released || this.releases !== release) return
    this.released = false
    this.tryWakeCreditWaiters()
  }

  private waitForCredit(): Promise<void> {
    const { shutDown } = this
    if (shutDown !== null) return shutDown.error ? Promise.reject(shutDown.error) : resolvedPromise
    this.unyieldedBytes = 0
    const waiters = (this.waiters ??= new Fifo())
    return new Promise<void>((resolve, reject) => waiters.push({ resolve, reject }))
  }
}

const resolvedPromise = Promise.resolve()
