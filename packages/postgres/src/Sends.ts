export { Sends, MAX_BYTES, assertSize }

import { setTimeout as sleep } from 'node:timers/promises'
import {
  BackendError,
  NotRunError,
  unansweredWrite,
  ChannelOverflowError,
  createDeferred,
  getBroadcastConfig,
  Outage,
  type Deferred,
} from 'telefunc/__internal'
import type { CommitResult } from '@telefunc/room/backend'
import { failure, transient, type Connection } from './Connection.js'
import type { Kind, Subscriptions } from './Subscriptions.js'

// Count framing, keys and the promise while a send is pending.
const PENDING_OVERHEAD = 8192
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
}

type Kept = { key: string; token: string; bytes: number; until: number }
type Budget = { bytes: number; messages: Set<Kept> }

const publish = 'select telefunc.publish($1, $2, $3::text::jsonb, $4, $5::text::jsonb) as value'

function assertSize(size: number): void {
  if (size > MAX_BYTES) throw new ChannelOverflowError(`Telefunc's Postgres backend takes at most ${MAX_BYTES} bytes.`)
}

class Sends {
  private number = 0
  private readonly waiting: Waiting[] = []
  private held = 0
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
    const bytes = this.hold(size, route.kind)
    const answer = createDeferred<CommitResult>()
    const frame = { ...route, payload: Buffer.from(payload).toString('base64'), keep: 0 }
    this.waiting.push({ frame, bytes, reliable, answer, until, madeAt: performance.now() })
    if (!this.busy) {
      this.busy = true
      queueMicrotask(() => void this.flush())
    }
    return answer.promise
  }

  private hold(size: number, kind: Kind): number {
    const bytes = size + PENDING_OVERHEAD
    const waiting = kind !== 'room' || this.outage
    if (waiting && this.held && this.held + bytes > getBroadcastConfig().maxMemory) {
      throw new ChannelOverflowError('Pending sends exceed config.broadcast.maxMemory. Await each publish.')
    }
    this.held += bytes
    return bytes
  }

  private async flush(): Promise<void> {
    while (this.waiting.length) {
      const first = this.waiting[0]
      if (!first) break
      let bytes = 0
      let count = 0
      const channels = new Set<string>()
      for (const item of this.waiting) {
        if (first.until !== item.until) break
        if (first.reliable !== item.reliable || (count && bytes + item.bytes > 1024 * 1024)) break
        for (const route of item.frame.channels) channels.add(route)
        bytes += item.bytes
        count++
      }
      const batch = this.waiting.splice(0, count)
      try {
        await this.subscriptions.beforeSend(channels)
        const results = await this.publish(batch, first)
        for (const [i, result] of results.entries()) batch[i]?.answer.resolve(result)
      } catch (error) {
        for (const item of batch) item.answer.reject(error)
      }
      this.held -= bytes
    }
    this.busy = false
  }

  private async publish(batch: Waiting[], { reliable, madeAt, until }: Waiting): Promise<CommitResult[]> {
    const { reconnectTimeout } = getBroadcastConfig()
    const number = String(++this.number)
    let unanswered: BackendError | undefined
    if (this.outage && reconnectTimeout > 0 && performance.now() >= (until ?? this.outage.expiresAt(madeAt))) {
      throw failure(null)
    }
    const evicted: string[] = []
    if (reliable && reconnectTimeout) this.keep(batch, evicted)
    const frames = JSON.stringify(batch.map((item) => item.frame))
    const args = [this.connection.server, number, frames, String(reconnectTimeout), JSON.stringify(evicted)]
    for (;;) {
      try {
        const results = await this.connection.query<CommitResult[] | null>(publish, args, 'message')
        if (!results) throw unansweredWrite('message', 'failed', 'Postgres lost the answer to this publish.')
        this.outage = undefined
        this.connection.collectLater()
        return results
      } catch (error) {
        if (!(error instanceof BackendError)) throw error
        if (!(error instanceof NotRunError)) unanswered ??= error
        this.outage ??= new Outage()
        const left = (until ?? this.outage.expiresAt(madeAt)) - performance.now()
        if (!transient(error) || !reliable || left <= 0) throw unanswered ?? error
        await sleep(Math.min(this.outage.nextDelay(), left))
      }
    }
  }

  // The newest messages fit first. A message leaves both budgets when either one fills.
  private keep(batch: Waiting[], evicted: string[]): void {
    const { reconnectTimeout, maxMemory, maxKeyMemory } = getBroadcastConfig()
    const now = performance.now()
    for (const { frame, bytes } of batch) {
      const size = bytes - PENDING_OVERHEAD + 128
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
      this.trim(route, maxKeyMemory, now, evicted)
      this.trim(this.kept, maxMemory, now, evicted)
    }
  }

  private trim(budget: Budget, limit: number, now: number, evicted: string[]): void {
    for (const message of budget.messages) {
      if (message.until > now && budget.bytes <= limit) break
      const route = this.keys.get(message.key)
      if (!route) continue
      for (const list of [route, this.kept]) {
        list.messages.delete(message)
        list.bytes -= message.bytes
      }
      if (!route.bytes) this.keys.delete(message.key)
      if (message.until > now) evicted.push(message.token)
    }
  }
}
