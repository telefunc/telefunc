export { Sends, MAX_BYTES, assertSize }

import { setTimeout as sleep } from 'node:timers/promises'
import {
  type BackendError,
  NotRunError,
  unansweredWrite,
  ChannelOverflowError,
  createDeferred,
  getBroadcastConfig,
  Outage,
  WaitingBytes,
  type Deferred,
} from 'telefunc/__internal'
import type { CommitResult } from '@telefunc/room/backend'
import { failure, transient, type Connection } from './Connection.js'
import type { Kind, Subscriptions } from './Subscriptions.js'

const MAX_BYTES = 28 * 1024 * 1024
type Frame = {
  name: string
  channels: string[]
  kind: Kind
  lossy: boolean
  token?: string
  payload: string
  keep: number
}
type Waiting = {
  frame: Frame
  bytes: number
  reliable: boolean
  answer: Deferred<CommitResult>
  madeAt: number
  until?: number
  firstError?: NotRunError
}

type Kept = { key: string; token: string; bytes: number; until: number }
type Budget = { bytes: number; messages: Set<Kept> }

const publish = 'select telefunc.publish($1, $2, $3::text::jsonb, $4, $5::text::jsonb) as value'

function assertSize(size: number): void {
  if (size > MAX_BYTES) throw new ChannelOverflowError(`Telefunc's Postgres backend takes at most ${MAX_BYTES} bytes.`)
}

class Sends {
  private number = 0
  private waiting: Waiting[] = []
  readonly waitingBytes = new WaitingBytes()
  private busy = false
  private outage?: Outage
  private readonly kept: Budget = { bytes: 0, messages: new Set() }
  private readonly keys = new Map<string, Budget>()

  constructor(
    private readonly connection: Connection,
    private readonly subscriptions: Subscriptions,
  ) {}

  async send(
    route: Omit<Frame, 'payload' | 'keep'>,
    payload: Uint8Array | string,
    reliable: boolean,
    until?: number,
  ): Promise<CommitResult> {
    const size = Buffer.byteLength(payload)
    assertSize(size)
    const bytes = size + WaitingBytes.overhead
    if (!this.waitingBytes.tryHold(bytes))
      throw new ChannelOverflowError('Pending sends exceed config.broadcast.maxMemory. Await each publish.')
    const answer = createDeferred<CommitResult>()
    const frame = { ...route, payload: Buffer.from(payload).toString('base64'), keep: 0 }
    this.waiting.push({ frame, bytes, reliable, answer, until, madeAt: performance.now() })
    if (!this.busy) {
      this.busy = true
      queueMicrotask(() => void this.flush())
    }
    return answer.promise
  }

  private async flush(): Promise<void> {
    while (this.waiting.length) {
      const first = this.waiting[0]
      if (!first) break
      let bytes = 0
      let count = 0
      const pending = this.subscriptions.pendingStarts(first.frame.channels)
      for (const item of this.waiting) {
        if (first.reliable !== item.reliable || (count && bytes + item.bytes > 1024 * 1024)) break
        if (count && (pending.length || this.subscriptions.pendingStarts(item.frame.channels).length)) break
        bytes += item.bytes
        count++
      }
      const batch = this.waiting.splice(0, count)
      try {
        if (pending.length) await Promise.all(pending)
        const results = await this.publish(batch, first.reliable)
        if (results === 'requeued') continue
        for (const [i, result] of results.entries()) batch[i]?.answer.resolve(result)
      } catch (error) {
        for (const item of batch) item.answer.reject(error)
      }
      this.waitingBytes.release(bytes)
    }
    this.busy = false
  }

  private async publish(batch: Waiting[], reliable: boolean): Promise<CommitResult[] | 'requeued'> {
    const { reconnectTimeout } = getBroadcastConfig()
    const number = String(++this.number)
    let unanswered: BackendError | undefined
    const added: Kept[] = []
    const evicted = new Set<Kept>()
    if (reliable && reconnectTimeout) this.keep(batch, added, evicted)
    const tokens = []
    const now = performance.now()
    for (const message of evicted) if (message.until > now) tokens.push(message.token)
    const frames = JSON.stringify(batch.map((item) => item.frame))
    const args = [this.connection.server, number, frames, String(reconnectTimeout), JSON.stringify(tokens)]
    for (;;) {
      try {
        const results = await this.connection.query<CommitResult[] | null>(publish, args, 'message')
        if (!results) throw unansweredWrite('message', 'failed', 'Postgres lost the answer to this publish.')
        if (!unanswered) this.remove(evicted)
        this.outage = undefined
        this.connection.collectLater()
        return results
      } catch (error) {
        if (!unanswered && error instanceof NotRunError) this.remove(added)
        else if (!unanswered) this.remove(evicted)
        if (!transient(error) || !reliable) throw unanswered ?? error
        this.outage ??= new Outage()
        const outage = this.outage
        if (!unanswered && error instanceof NotRunError) {
          await this.requeue(batch, outage, error)
          return 'requeued'
        }
        this.expire(outage, error)
        // Postgres may have committed the statement. Only the same batch number can recover its answers.
        unanswered ??= error
        const left = this.expireSent(batch, outage, unanswered)
        if (left === Infinity) throw unanswered
        await sleep(Math.min(outage.nextDelay(), left))
      }
    }
  }

  /** Postgres ran none of these: they go first at the next try, each until its time is up. */
  private async requeue(batch: Waiting[], outage: Outage, error: NotRunError): Promise<void> {
    for (const item of batch) item.firstError ??= error
    this.waiting.unshift(...batch)
    const left = this.expire(outage, error)
    if (left < Infinity) await sleep(Math.min(outage.nextDelay(), left))
  }

  /** Rejects the messages of an unanswered statement whose time is up. Returns how long the next one has. */
  private expireSent(batch: Waiting[], outage: Outage, error: BackendError): number {
    const now = performance.now()
    let next = Infinity
    for (const item of batch) {
      const until = item.until ?? outage.expiresAt(item.madeAt)
      if (until > now) next = Math.min(next, until)
      else item.answer.reject(error)
    }
    return next - now
  }

  private expire(outage: Outage, error: BackendError): number {
    const now = performance.now()
    let next = Infinity
    this.waiting = this.waiting.filter((item) => {
      // A busy Postgres refused only the messages it was sent.
      if (error.code === 'unavailable' && !item.firstError) return true
      const until = item.until ?? outage.expiresAt(item.madeAt)
      if (until > now) {
        if (item.firstError) next = Math.min(next, until)
        return true
      }
      item.answer.reject(item.firstError ?? failure(null))
      this.waitingBytes.release(item.bytes)
      return false
    })
    return next - now
  }

  // The newest messages fit first. A message leaves both budgets when either one fills.
  private keep(batch: Waiting[], added: Kept[], evicted: Set<Kept>): void {
    const { reconnectTimeout, maxMemory, maxKeyMemory } = getBroadcastConfig()
    const now = performance.now()
    const routes = new Set<Budget>()
    for (const { frame, bytes } of batch) {
      const size = bytes - WaitingBytes.overhead + 128
      if (size > maxKeyMemory || size > maxMemory) continue
      const key = frame.name + frame.kind
      const route = this.keys.get(key) ?? { bytes: 0, messages: new Set<Kept>() }
      this.keys.set(key, route)
      frame.keep = reconnectTimeout
      frame.token ??= crypto.randomUUID()
      const message = { key, token: frame.token, bytes: size, until: now + reconnectTimeout }
      for (const budget of [route, this.kept]) {
        budget.messages.add(message)
        budget.bytes += size
      }
      added.push(message)
      routes.add(route)
    }
    let total = this.kept.bytes
    for (const route of routes) {
      let bytes = route.bytes
      for (const message of route.messages) {
        if (bytes <= maxKeyMemory) break
        evicted.add(message)
        bytes -= message.bytes
        total -= message.bytes
      }
    }
    for (const message of this.kept.messages) {
      if (message.until > now && total <= maxMemory) break
      if (evicted.has(message)) continue
      evicted.add(message)
      total -= message.bytes
    }
  }

  private remove(messages: Iterable<Kept>): void {
    for (const message of messages) {
      const route = this.keys.get(message.key)
      if (!route) continue
      for (const budget of [route, this.kept]) {
        budget.messages.delete(message)
        budget.bytes -= message.bytes
      }
      if (!route.bytes) this.keys.delete(message.key)
    }
  }
}
