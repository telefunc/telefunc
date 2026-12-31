export { ChannelLifecycle }
export type { ChannelLifecycleOwner, EndingFrame, EndingSide }

import { invokeChannelListener, type ChannelCloseCallback, type ChannelCloseResult } from './channel.js'
import { ChannelClosedError, ChannelCloseUnknownError } from './channelErrors.js'
import { END_CAUSE } from './endCause.js'
import { assertProtocol } from '../wire/protocolViolation.js'
import { assert } from '../../utils/assert.js'
import { Abort, type AbortError } from '../../shared/Abort.js'
import { Listeners } from '../../utils/Listeners.js'
import { untether } from '../../utils/wrapProxy.js'
import { isPromise } from '../../utils/isPromise.js'
import { createDeferred, type Deferred } from '../../utils/createDeferred.js'
import { DeadlineTimer } from './DeadlineTimer.js'

/** The channel operations needed to shut down or handle callback errors. */
interface ChannelLifecycleOwner {
  /** Flush the newest lossy send before closing stops further sends. */
  _stopSending(): void
  /** Queue the close frame after all outstanding messages. */
  _sendEnding(frame: EndingFrame): void
  /** Release channel resources and settle outstanding work. */
  _finalize(err: Error | undefined): void
  /** Record that the peer closed and no longer needs any outbound frames. */
  _otherEnded(): void
  /** A callback threw `Abort` before the channel ended. */
  _abortFromCallback(err: AbortError): void
}

type EndingSide = 'page' | 'server'

/** The frames a graceful close sends, each sequenced behind every message its end still owes:
 *  - `close`: CLOSE, "I send nothing more; close within `timeoutMs`". The end that begins the close sends it once; the
 *    end that follows sends it again only to ask for a shorter deadline, always after its `closeAck`.
 *  - `closeAck`: CLOSE_ACK, the follower's own "I send nothing more", sent the moment the CLOSE arrives.
 *  - `closeDone`: CLOSE_DONE, "my side of the close is done": its acknowledged sends are answered and its `onClose()`
 *    cleanup settled. The deciding end sends its own only once it has the other's, so from it, it means "closed".
 *  - `timedOut`: ERROR CLOSE_TIMED_OUT, the deciding end's deadline passed first. */
type EndingFrame =
  | { kind: 'close'; timeoutMs: number }
  | { kind: 'closeAck' }
  | { kind: 'closeDone' }
  | { kind: 'timedOut' }

/** The closing roles and the deadline each side enforces. */
type Closing =
  /** Sent CLOSE and awaits the peer’s response. */
  | { role: 'initiator'; timerAt: number }
  /** Owns the deadline and alone sends a graceful verdict: the end whose CLOSE went first, or the server on a cross.
   *  The other end stopped sending; `peerDone`: its CLOSE_DONE arrived. */
  | { role: 'decider'; timerAt: number; peerDone: boolean }
  /** Waits for the decider's verdict, at most the close's timeout and the reconnect window past the CLOSE. The other end
   *  stopped sending; `sentDone`: this end sent its CLOSE_DONE. */
  | { role: 'follower'; timerAt: number; sentDone: boolean }

type Ending =
  /** `endWith()` sends its own terminal word, as an abort does. */
  | { tag: 'sending-own-end' }
  /** It ended: with `error`, or gracefully. `sentOwnEnd`: with a terminal word of its own, sent behind everything it
   *  sent before. */
  | { tag: 'ended'; error: Error | undefined; sentOwnEnd: boolean }

type ChannelLifecycleOptions = {
  owner: ChannelLifecycleOwner
  side: EndingSide
  /** How long the other end's frames may take to arrive across reconnects. */
  reconnectWindowMs: () => number
  /** Reports what a callback throws or rejects with, other than `Abort` before the end and the channel's own end. */
  reportError: (err: unknown) => void
}

/** A channel end's open and close callbacks and how it ends: its timer, its `onClose()` cleanup, the
 *  acknowledged sends its close waits for, and the promises that tell the outcome. */
class ChannelLifecycle {
  private readonly owner: ChannelLifecycleOwner
  private readonly reportError: (err: unknown) => void
  private readonly side: EndingSide
  private readonly reconnectWindowMs: () => number
  /** The handshake state between the start and end of a graceful close. */
  private closing: Closing | null = null
  private ending: Ending | null = null
  private owed = 0
  /** The state of the close callbacks. */
  private cleanup: 'idle' | 'running' | 'settled' = 'idle'
  private openListeners = new Listeners<() => void>()
  private didFireOpen = false
  private disconnectListeners = new Listeners<() => void>()
  private reconnectListeners = new Listeners<() => void>()
  private changeListeners = new Listeners<() => void>()
  /** `connected` and `stopped` as the change callbacks last heard of them. */
  private toldConnected = false
  private toldStopped = false
  /** Undefined until the first open, unless the response already established the connection. */
  private isConnected: boolean | undefined
  private closeListeners = new Listeners<ChannelCloseCallback>()
  /** Counts pending cleanup callbacks and the active dispatch loop. */
  private runningCleanup = 0
  private readonly timer = new DeadlineTimer()
  /** The cached error for sends attempted after the channel ends. */
  private sendAfterEndError: ChannelClosedError | undefined = undefined

  /** Create the public promises on first access. */
  private openedDeferred: Deferred<void> | null = null
  private closedDeferred: Deferred<ChannelCloseResult> | null = null

  get opened(): Promise<void> {
    if (this.openedDeferred === null) {
      const opened = createDeferred()
      this.openedDeferred = opened
      if (this.didFireOpen) opened.resolve()
      else if (this.ended) opened.reject(this.closeError ?? new ChannelClosedError())
      opened.promise.catch(() => {})
    }
    return this.openedDeferred.promise
  }

  /** Resolves with the channel's close result (`null` on clean close, else the error). */
  get closed(): Promise<ChannelCloseResult> {
    if (this.closedDeferred === null) {
      const closed = createDeferred<ChannelCloseResult>()
      this.closedDeferred = closed
      if (this.ended) closed.resolve(this.outcome)
    }
    return this.closedDeferred.promise
  }

  constructor({ owner, side, reconnectWindowMs, reportError }: ChannelLifecycleOptions) {
    this.owner = owner
    this.reportError = reportError
    this.side = side
    this.reconnectWindowMs = reconnectWindowMs
  }

  markConnectedByResponse(): void {
    if (this.isConnected !== undefined) return
    this.isConnected = true
    this.toldConnected = true
  }

  get connected(): boolean {
    return this.isConnected === true
  }

  get ended(): boolean {
    return this.ending?.tag === 'ended'
  }

  /** Whether the channel has stopped accepting sends. */
  get stopped(): boolean {
    return this.closing !== null || this.ending !== null
  }

  /** Its close callbacks have been called. */
  get closeFired(): boolean {
    return this.cleanup !== 'idle'
  }

  /** The error that ended the channel, if any. */
  get closeError(): Error | undefined {
    return this.ending?.tag === 'ended' ? this.ending.error : undefined
  }

  /** The close result is null for a graceful close. */
  private get outcome(): ChannelCloseResult {
    return this.closeError ?? null
  }

  onOpen(callback: () => void, options?: { signal?: AbortSignal }): () => void {
    if (!this.didFireOpen) {
      // Skip registering open listeners after the channel ends to avoid retaining their abort listeners.
      if (this.ended) return () => {}
      return this.openListeners.add(callback, options)
    }
    if (!options?.signal?.aborted) this.invokeCallback(callback)
    return () => {}
  }

  onDisconnect(callback: () => void, options?: { signal?: AbortSignal }): () => void {
    return this.addUntilClose(this.disconnectListeners, callback, options)
  }

  onReconnect(callback: () => void, options?: { signal?: AbortSignal }): () => void {
    return this.addUntilClose(this.reconnectListeners, callback, options)
  }

  onChange(callback: () => void, options?: { signal?: AbortSignal }): () => void {
    return this.addUntilClose(this.changeListeners, callback, options)
  }

  /** Adds a callback the close removes; none is added once the close callbacks were called. */
  private addUntilClose<T>(listeners: Listeners<T>, callback: T, options?: { signal?: AbortSignal }): () => void {
    if (this.closeFired) return () => {}
    const remove = listeners.add(callback, options)
    untether(remove)
    return remove
  }

  /** Its peer attached: the onOpen callbacks run the first time, the
   *  onReconnect ones after a disconnect. */
  fireOpen(): void {
    if (this.didFireOpen) {
      this.fireReconnect()
      return
    }
    const reconnect = this.isConnected === false
    this.didFireOpen = true
    this.isConnected = true
    this.openedDeferred?.resolve()
    this.tellChange()
    this.invokeAll(this.openListeners)
    this.openListeners.clear()
    if (reconnect) this.invokeAll(this.reconnectListeners)
  }

  /** Its peer attached again, also while closing: the onReconnect
   *  callbacks run if it was disconnected. */
  fireReconnect(): void {
    if (!this.didFireOpen || this.isConnected || this.closeFired) return
    this.isConnected = true
    this.tellChange()
    this.invokeAll(this.reconnectListeners)
  }

  /** Its peer went away, and may come back. */
  fireDisconnect(): void {
    if (!this.isConnected) return
    this.isConnected = false
    this.tellChange()
    this.invokeAll(this.disconnectListeners)
  }

  /** Runs the onChange callbacks where `connected` or `stopped` has a new value. */
  private tellChange(): void {
    const { connected, stopped } = this
    if (connected === this.toldConnected && stopped === this.toldStopped) return
    this.toldConnected = connected
    this.toldStopped = stopped
    this.invokeAll(this.changeListeners)
  }

  /** Calls each of `listeners`, until one throws `Abort`. */
  private invokeAll(listeners: Listeners<() => void>): void {
    for (const { listener } of listeners.list()) {
      if (!listener) continue
      if (this.invokeCallback(listener)) return
    }
  }

  private invokeCallback(callback: () => void): boolean {
    return invokeChannelListener(callback, [], (err) => this.handleCallbackError(err)) === true
  }

  /** A callback's `Abort` aborts the channel: true where `err` is one. A send the callback made after the end raced
   *  the end, as a send it awaited does, so what that send threw isn't reported either. */
  handleCallbackError(err: unknown): boolean {
    if (err instanceof Abort) {
      this.owner._abortFromCallback(err)
      return true
    }
    if (this.sendAfterEndError === undefined || err !== this.sendAfterEndError) this.report(err)
    return false
  }

  /** Once closed, all refused sends share an error whose cause is the close error. */
  sendRefusal(): ChannelClosedError {
    if (!this.ended) return new ChannelClosedError()
    this.sendAfterEndError ??= new ChannelClosedError(undefined, this.closeError && { cause: this.closeError })
    return this.sendAfterEndError
  }

  /** Ignore the close error because the shared close promise already reports it. */
  private report(err: unknown): void {
    if (this.closeError !== undefined && err === this.closeError) return
    this.reportError(err)
  }

  onClose(callback: ChannelCloseCallback, options?: { signal?: AbortSignal }): () => void {
    if (!this.closeFired) return this.addUntilClose(this.closeListeners, callback, options)
    if (!options?.signal?.aborted) void this.invokeCloseCallback(callback, this.outcome)
    return () => {}
  }

  /** The app's `close()`: begins the close, or asks the one under way for `timeoutMs` at most. Every call resolves with
   *  the one outcome, `closed`'s. `peerAbsent`: no page will ever attach. */
  close(timeoutMs: number, { peerAbsent = false } = {}): Promise<ChannelCloseResult> {
    const closed = this.closed
    this.beginClose(timeoutMs, peerAbsent)
    return closed
  }

  /** The app closes this end within `timeoutMs`. `peerAbsent`: no other end is there to wait for, so it decides alone;
   *  its frames still go, for one that attaches later. */
  private beginClose(timeoutMs: number, peerAbsent: boolean): void {
    if (this.ended) return
    const at = performance.now() + timeoutMs
    const { closing } = this
    if (closing === null) {
      const begun: Closing = peerAbsent
        ? { role: 'decider', timerAt: Number.POSITIVE_INFINITY, peerDone: true }
        : { role: 'initiator', timerAt: Number.POSITIVE_INFINITY }
      this.closing = begun
      // Armed before the send, which can end the channel at once: its end disarms the timer.
      this.setTimer(begun, at)
      this.owner._stopSending()
      this.owner._sendEnding({ kind: 'close', timeoutMs })
      this.tellChange()
    } else if (closing.role === 'follower') {
      // Only the decider enforces the shared deadline, so a follower requests a shorter one.
      if (at + this.reconnectWindowMs() >= closing.timerAt) return
      this.setTimer(closing, at + this.reconnectWindowMs())
      this.owner._sendEnding({ kind: 'close', timeoutMs })
      return
    } else if (at < closing.timerAt) this.setTimer(closing, at)
    this.progress()
  }

  /** Handle the peer's CLOSE while the channel is still active. */
  peerClose(timeoutMs: number): void {
    const at = performance.now() + timeoutMs
    const { closing } = this
    if (closing === null) {
      const follower: Closing = { role: 'follower', timerAt: Number.POSITIVE_INFINITY, sentDone: false }
      this.closing = follower
      this.setTimer(follower, at + this.reconnectWindowMs())
      this.owner._stopSending()
      this.owner._sendEnding({ kind: 'closeAck' })
      this.tellChange()
      return this.progress()
    }
    switch (closing.role) {
      case 'initiator':
        // Both sides sent CLOSE independently, so the server decides the result.
        if (this.side === 'server') {
          const decider: Closing = { role: 'decider', timerAt: closing.timerAt, peerDone: false }
          this.closing = decider
          if (at < decider.timerAt) this.setTimer(decider, at)
        } else {
          const follower: Closing = { role: 'follower', timerAt: closing.timerAt, sentDone: false }
          this.closing = follower
          this.setTimer(follower, Math.min(follower.timerAt, at) + this.reconnectWindowMs())
        }
        break
      case 'decider':
        // The follower asks for a shorter deadline: its CLOSE_ACK, or its crossing CLOSE, came first.
        if (at < closing.timerAt) this.setTimer(closing, at)
        break
      case 'follower':
        assertProtocol(false, 'a second CLOSE from the deciding end')
    }
    this.progress()
  }

  peerCloseAck(): void {
    const { closing } = this
    assertProtocol(closing !== null && closing.role === 'initiator', 'CLOSE_ACK without a CLOSE')
    this.closing = { role: 'decider', timerAt: closing.timerAt, peerDone: false }
    this.progress()
  }

  peerCloseDone(): void {
    const { closing } = this
    assertProtocol(closing !== null && closing.role !== 'initiator', 'CLOSE_DONE before its boundary')
    if (closing.role === 'follower') {
      this.owner._otherEnded()
      return this.finish(undefined)
    }
    closing.peerDone = true
    this.progress()
  }

  /** End the channel once; finish even if sending the optional terminal frame throws. */
  endWith(err: Error | undefined, send?: () => void): boolean {
    if (this.ended) return false
    if (send === undefined) {
      this.finish(err)
      return true
    }
    this.ending = { tag: 'sending-own-end' }
    let sent = false
    try {
      send()
      sent = true
    } finally {
      this.finish(err, sent)
    }
    return true
  }

  /** A lost connection makes the close result unknown unless the decider already has the peer's CLOSE_DONE. */
  connectionLost(err: Error): void {
    const { closing } = this
    if (closing?.role === 'decider' && closing.peerDone) return
    this.endWith(closing === null ? err : new ChannelCloseUnknownError({ cause: err }))
  }

  /** What a send still waiting for credit settles with as the channel ends. Its frame already went: it resolves where
   *  that frame is ahead of an end the other side reads, a graceful close or this end's own terminal word (`abort()`),
   *  and rejects with the channel's outcome otherwise, a page that left included. */
  get waitingSendOutcome(): Error | undefined {
    const { ending } = this
    assert(ending !== null && ending.tag === 'ended')
    return ending.sentOwnEnd ? undefined : ending.error
  }

  /** The close waits for `promise`, an ack request's answer. */
  trackAck<T>(promise: Promise<T>): Promise<T> {
    this.owed++
    return promise.finally(() => {
      this.owed--
      this.progress()
    })
  }

  /** Invoke close callbacks and wait for every async cleanup promise within the close deadline. */
  private fireClose(err: Error | undefined): void {
    this.runningCleanup = 1
    this.isConnected = false
    this.tellChange()
    for (const { listener } of this.closeListeners.list()) {
      if (!listener) continue
      const pending = this.invokeCloseCallback(listener, err ?? null)
      if (pending !== undefined) void this.trackCloseListener(pending)
    }
    this.closeListeners.clear()
    this.disconnectListeners.clear()
    this.reconnectListeners.clear()
    this.changeListeners.clear()
    this.cleanupStepDone()
  }

  private async trackCloseListener(pending: Promise<void>): Promise<void> {
    this.runningCleanup++
    try {
      await pending
    } finally {
      this.cleanupStepDone()
    }
  }

  private cleanupStepDone(): void {
    if (--this.runningCleanup !== 0) return
    if (this.cleanup === 'running') this.cleanup = 'settled'
    this.progress()
  }

  /** Invoke the callback and handle its errors whether it throws or returns a rejected promise. */
  private invokeCloseCallback(callback: ChannelCloseCallback, err: Error | null): Promise<void> | undefined {
    try {
      const pending = callback(err)
      if (!isPromise(pending)) return undefined
      return pending.catch((e: unknown) => this.closeCallbackFailed(e))
    } catch (callbackErr) {
      this.closeCallbackFailed(callbackErr)
      return undefined
    }
  }

  private closeCallbackFailed(err: unknown): void {
    if (err instanceof Abort && !this.ended) this.owner._abortFromCallback(err)
    else this.report(err)
  }

  private timerFired(): void {
    const { closing } = this
    assert(closing !== null)
    if (closing.role === 'follower') return this.finish(new ChannelCloseUnknownError())
    this.progress()
  }

  private setTimer(closing: Closing, at: number): void {
    closing.timerAt = at
    if (at !== Number.POSITIVE_INFINITY) this.timer.arm(at, () => this.timerFired())
  }

  private progress(): void {
    const { closing } = this
    if (this.ended || closing === null) return
    // Start cleanup after the peer stops sending (any role but initiator) and answers all outstanding acknowledgements.
    const peerStoppedSending = closing.role !== 'initiator'
    if (this.cleanup === 'idle' && peerStoppedSending && this.owed === 0) {
      this.cleanup = 'running'
      this.fireClose(undefined)
      if (this.ended) return
    }
    if (closing.role === 'follower') {
      if (this.cleanup === 'settled' && !closing.sentDone) {
        closing.sentDone = true
        this.owner._sendEnding({ kind: 'closeDone' })
      }
      return
    }
    // Check the deadline before sending a successful close verdict.
    if (performance.now() >= closing.timerAt) {
      this.owner._sendEnding({ kind: 'timedOut' })
      // Sending the timeout frame can synchronously end the channel.
      if (this.ended) return
      return this.finish(END_CAUSE.closeTimedOut.error())
    }
    // The verdict waits for both ends: the peer's CLOSE_DONE and this end's settled close callbacks.
    if (closing.role !== 'decider' || !closing.peerDone) return
    if (this.cleanup !== 'settled') return
    this.owner._sendEnding({ kind: 'closeDone' })
    this.finish(undefined)
  }

  private finish(err: Error | undefined, sentOwnEnd = false): void {
    this.ending = { tag: 'ended', error: err, sentOwnEnd }
    this.closing = null
    this.timer.disarm()
    const firesClose = this.cleanup === 'idle'
    if (firesClose) this.cleanup = 'running'
    this.owner._finalize(err)
    if (!this.didFireOpen) this.openedDeferred?.reject(err ?? new ChannelClosedError())
    this.closedDeferred?.resolve(this.outcome)
    this.openListeners.clear()
    if (firesClose) this.fireClose(err)
  }
}
