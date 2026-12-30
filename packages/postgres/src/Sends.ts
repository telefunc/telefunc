export { Sends, MAX_BYTES }

import { setTimeout as sleep } from 'node:timers/promises'
import {
  BackendError,
  ChannelOverflowError,
  createDeferred,
  getBroadcastConfig,
  Outage,
  type Deferred,
} from 'telefunc/__internal'
import type { CommitResult, SteppedMessage } from '@telefunc/room/backend'
import { failure, transient, type Connection } from './Connection.js'
import type { Kind, Subscriptions } from './Subscriptions.js'

// Count framing, keys and the promise while a send is pending.
const PENDING_OVERHEAD = 8192
const MAX_BYTES = 28 * 1024 * 1024
type Frame = {
  name: string
  channels: string[]
  routes?: string[]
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
}

const publish = 'select telefunc.publish($1, $2, $3::text::jsonb, $4, $5) as value'

class Sends {
  private number = 0
  private readonly waiting: Waiting[] = []
  private held = 0
  private busy = false
  private outage?: Outage
  private recent = { total: 0, routes: new Map<string, number>() }
  private older = { total: 0, routes: new Map<string, number>() }
  private since = performance.now()

  constructor(
    private readonly connection: Connection,
    private readonly subscriptions: Subscriptions,
  ) {}

  async send(
    route: Omit<Frame, 'payload' | 'keep'>,
    payload: Uint8Array | string,
    reliable: boolean,
  ): Promise<CommitResult> {
    const size = Buffer.byteLength(payload)
    if (size > MAX_BYTES)
      throw new ChannelOverflowError(`Telefunc's Postgres backend takes at most ${MAX_BYTES} bytes.`)
    const bytes = this.hold(size)
    const answer = createDeferred<CommitResult>()
    const frame = { ...route, payload: Buffer.from(payload).toString('base64'), keep: 0 }
    this.waiting.push({ frame, bytes, reliable, answer, madeAt: performance.now() })
    if (!this.busy) {
      this.busy = true
      queueMicrotask(() => void this.flush())
    }
    return answer.promise
  }

  private hold(size: number): number {
    const bytes = size + PENDING_OVERHEAD
    if (this.held && this.held + bytes > getBroadcastConfig().maxMemory) {
      throw new ChannelOverflowError('Pending sends exceed config.broadcast.maxMemory. Await each publish.')
    }
    this.held += bytes
    return bytes
  }

  async step<Done, Sent>(message: SteppedMessage<Done, Sent>): Promise<Done> {
    const bytes = this.hold(message.bytes())
    const outage = new Outage()
    const until = outage.expiresAt(performance.now())
    try {
      for (;;) {
        try {
          return await message.step()
        } catch (error) {
          const left = until - performance.now()
          if (!transient(error) || error.outcome !== 'not-run' || left <= 0) throw error
          await sleep(Math.min(outage.nextDelay(), left))
        }
      }
    } finally {
      this.held -= bytes
    }
  }

  private async flush(): Promise<void> {
    while (this.waiting.length) {
      const first = this.waiting[0]
      if (!first) break
      let bytes = 0
      let count = 0
      const channels = new Set<string>()
      for (const item of this.waiting) {
        if (first.reliable !== item.reliable || (count && bytes + item.bytes > 1024 * 1024)) break
        for (const route of item.frame.channels) channels.add(route)
        bytes += item.bytes
        count++
      }
      const batch = this.waiting.splice(0, count)
      try {
        await Promise.all(this.subscriptions.beforeSend(channels))
        const results = await this.publish(batch, first)
        for (const [i, result] of results.entries()) batch[i]?.answer.resolve(result)
      } catch (error) {
        for (const item of batch) item.answer.reject(error)
      }
      this.held -= bytes
    }
    this.busy = false
  }

  private async publish(batch: Waiting[], { reliable, madeAt }: Waiting): Promise<CommitResult[]> {
    const { reconnectTimeout } = getBroadcastConfig()
    const number = String(++this.number)
    const lifetime = String(reconnectTimeout + 60_000)
    const frames = JSON.stringify(
      batch.map(({ frame, bytes }) => {
        if (reliable) frame.keep = this.keep(frame, bytes - PENDING_OVERHEAD + 128)
        return frame
      }),
    )
    let uncertain = false
    if (this.outage && reconnectTimeout > 0 && performance.now() >= this.outage.expiresAt(madeAt)) {
      throw failure(null)
    }
    for (;;) {
      try {
        const args = [this.connection.server, number, frames, lifetime, String(uncertain)]
        const results = await this.connection.query<CommitResult[] | null>(publish, args, true)
        if (!results)
          throw new BackendError({
            code: 'failed',
            outcome: 'may-have-run',
            message: 'Postgres no longer has the answer to this publish.',
          })
        this.outage = undefined
        this.connection.collectLater()
        return results
      } catch (error) {
        if (!(error instanceof BackendError)) throw error
        uncertain ||= error.outcome === 'may-have-run'
        this.outage ??= new Outage()
        const left = this.outage.expiresAt(madeAt) - performance.now()
        if (!transient(error) || !reliable || left <= 0) {
          if (!uncertain) throw error
          throw new BackendError({ code: error.code, message: error.message, outcome: 'may-have-run' })
        }
        await sleep(Math.min(this.outage.nextDelay(), left))
      }
    }
  }

  // The last two windows cover a whole reconnect timeout even just after a turn.
  private keep(frame: Frame, bytes: number): number {
    const { reconnectTimeout, maxMemory, maxKeyMemory } = getBroadcastConfig()
    if (!reconnectTimeout) return 0
    const now = performance.now()
    const age = now - this.since
    if (age >= reconnectTimeout) {
      this.older = this.recent
      if (age >= 2 * reconnectTimeout) this.older = { total: 0, routes: new Map() }
      this.recent = { total: 0, routes: new Map() }
      this.since = now
    }
    const key = frame.name + frame.kind
    if (this.older.total + this.recent.total + bytes > maxMemory) return 0
    const count = (this.recent.routes.get(key) ?? 0) + bytes
    if (count + (this.older.routes.get(key) ?? 0) > maxKeyMemory) return 0
    this.recent.total += bytes
    this.recent.routes.set(key, count)
    return reconnectTimeout
  }
}
