export { Subscriptions, channel }
export type { Source, Kind }

import { createHash } from 'node:crypto'
import { setTimeout as sleep } from 'node:timers/promises'
import {
  createDeferred,
  getBroadcastConfig,
  DriverAttempt,
  handleCallbackBug,
  markHandled,
  Outage,
  type BackendReceiver,
  type OrderingInfo,
} from 'telefunc/__internal'
import { failure, transient, type Connection } from './Connection.js'
import { readPage, starts } from './schema.js'

function channel(...parts: string[]): string {
  return 'tf_' + createHash('sha256').update(JSON.stringify(parts)).digest('hex').slice(0, 48)
}

type Kind = 'text' | 'binary' | 'room'
type Source = {
  channel: string
  kind: Kind
  reportGap(): void
}
type Mark = { seq: number; reliable: number; replay: number }
type Start = { id: string; channels: string[]; seq: number; reliable: Record<string, number> }
type Lane = { id: string; channels: string[]; seq: number; reliable: number; kind: Kind }
type Message = OrderingInfo & { id: string; kind: Kind; previous: number | null; payload: string }
type Page = { lanes: Lane[]; messages: Message[]; more: boolean }

class Attempt extends DriverAttempt {
  readonly started = createDeferred()
  readonly marks = new Map<string, Mark>()

  constructor(
    readonly source: Source,
    readonly receiver: BackendReceiver,
    readonly holder: string,
    private readonly remove: () => void,
  ) {
    super()
    markHandled(this.started.promise)
  }

  ready(): void {
    this.transition('ready')
    this.started.resolve()
  }

  away(): void {
    if (this.state() === 'ready') this.transition('away')
  }

  gap(): void {
    this.source.reportGap()
    this.transition('gapped')
  }

  end(error?: unknown): void {
    this.remove()
    this.transition('closed', error)
    if (error) this.started.reject(error)
    else this.started.resolve()
  }

  async unsubscribe(): Promise<void> {
    this.end()
  }
}

class Subscriptions {
  private readonly attempts = new Set<Attempt>()
  private readonly listening = new Set<string>()
  private readonly dirty = new Map<string, Set<string>>()
  private syncing = false
  private changed = false
  private generation = 0

  constructor(private readonly connection: Connection) {
    connection.notify = (route, lane) => {
      if (!this.listening.has(route) || !/^\d+$/.test(lane)) return
      this.ring(lane, route)
      this.schedule()
    }
    connection.disconnected = () => {
      this.generation++
      this.listening.clear()
      this.dirty.clear()
      for (const attempt of this.attempts) attempt.away()
      this.schedule(true)
    }
  }

  subscribe(source: Source, receiver: BackendReceiver, holder: string): DriverAttempt {
    const attempt = new Attempt(source, receiver, holder, () => {
      this.attempts.delete(attempt)
      this.schedule(true)
    })
    this.attempts.add(attempt)
    this.schedule(true)
    return attempt
  }

  beforeSend(channels: Set<string>): Promise<void>[] {
    const pending = []
    for (const attempt of this.attempts) {
      if (attempt.state() === 'establishing' && channels.has(attempt.source.channel))
        pending.push(attempt.started.promise)
    }
    return pending
  }

  private ring(lane: string, route: string): void {
    const routes = this.dirty.get(lane) ?? new Set()
    routes.add(route)
    this.dirty.set(lane, routes)
  }

  private schedule(changed = false): void {
    this.changed ||= changed
    if (this.syncing) return
    this.syncing = true
    queueMicrotask(() => void this.sync())
  }

  private async sync(): Promise<void> {
    let outage: Outage | undefined
    let deadline = 0
    while (this.changed || this.dirty.size) {
      const changed = this.changed
      this.changed = false
      if (!this.attempts.size) {
        this.dirty.clear()
        if (this.listening.size) this.connection.disconnect()
        break
      }
      try {
        if (!changed) {
          await this.drain(this.generation)
          continue
        }
        const session = await this.connection.listen()
        this.connection.hold()
        const generation = this.generation
        const routes = new Set(Array.from(this.attempts, (a) => a.source.channel))
        const commands = []
        for (const route of this.listening) if (!routes.has(route)) commands.push(`unlisten ${route}`)
        for (const route of routes) if (!this.listening.has(route)) commands.push(`listen ${route}`)
        if (commands.length) await session.query(commands.join(';'))
        if (this.generation !== generation) continue
        this.listening.clear()
        for (const route of routes) this.listening.add(route)
        const pending = [...this.attempts].filter((a) => a.state() !== 'ready' && routes.has(a.source.channel))
        if (pending.length) {
          const names = pending.map((a) => a.source.channel)
          const result = await session.query<{ lanes: Start[] }>(starts, [JSON.stringify(names)])
          if (this.generation !== generation) continue
          this.start(pending, result.lanes)
        }
        if (this.dirty.size) await this.drain(generation)
        if (this.generation !== generation) continue
        for (const attempt of pending) attempt.ready()
        outage = undefined
      } catch (reason) {
        const error = failure(reason)
        this.connection.disconnect()
        if (!transient(error)) {
          for (const attempt of this.attempts) attempt.end(error)
          break
        }
        this.changed = true
        if (!outage) {
          outage = new Outage()
          deadline = performance.now() + getBroadcastConfig().reconnectTimeout
        }
        if (performance.now() >= deadline) {
          for (const attempt of this.attempts) {
            if (attempt.state() === 'establishing') attempt.end(error)
          }
        }
        await sleep(outage.nextDelay())
      }
    }
    this.syncing = false
  }

  private start(attempts: Attempt[], lanes: Start[]): void {
    for (const attempt of attempts) {
      const { channel, kind } = attempt.source
      const first = attempt.state() === 'establishing'
      for (const lane of lanes) {
        if (!lane.channels.includes(channel)) continue
        if (first) {
          attempt.marks.set(lane.id, { seq: lane.seq, reliable: lane.reliable[kind] ?? 0, replay: 0 })
        } else {
          const mark = attempt.marks.get(lane.id) ?? { seq: 0, reliable: 0, replay: 0 }
          mark.replay = lane.seq
          attempt.marks.set(lane.id, mark)
          this.ring(lane.id, channel)
        }
      }
      if (first) attempt.ready()
    }
  }

  private async drain(generation: number): Promise<void> {
    const dirty = new Map(this.dirty)
    this.dirty.clear()
    const active = [...this.attempts].filter((a) => a.state() !== 'establishing')
    for (;;) {
      const requests = new Map<string, { id: string; kind: Kind; after_seq: number; replay: number }>()
      for (const [id, channels] of dirty) {
        for (const attempt of active) {
          const { channel, kind } = attempt.source
          if (!channels.has(channel)) continue
          const key = id + kind
          const mark = attempt.marks.get(id)
          const previous = requests.get(key)
          const after = mark?.seq ?? 0
          if (!previous || after < previous.after_seq) {
            requests.set(key, { id, kind, after_seq: after, replay: mark?.replay ?? 0 })
          }
        }
      }
      if (!requests.size) return
      const page = await this.connection.query<Page>(readPage, [JSON.stringify([...requests.values()])])
      if (generation !== this.generation) return
      const matches = new Map<string, Attempt[]>()
      for (const lane of page.lanes) {
        const attempts = active.filter((a) => a.source.kind === lane.kind && lane.channels.includes(a.source.channel))
        matches.set(lane.id + lane.kind, attempts)
      }
      for (const frame of page.messages) this.deliver(frame, matches.get(frame.id + frame.kind) ?? [])
      if (!page.more) {
        for (const lane of page.lanes) this.finish(lane, matches.get(lane.id + lane.kind) ?? [])
      }
      if (!page.more) return
    }
  }

  private deliver(frame: Message, attempts: Attempt[]): void {
    const holders = new Set<string>()
    for (const attempt of attempts) {
      const mark = attempt.marks.get(frame.id) ?? { seq: 0, reliable: 0, replay: 0 }
      if (attempt.state() === 'closed' || mark.seq >= frame.seq) continue
      if (frame.previous !== null) {
        if (mark.reliable !== frame.previous) attempt.gap()
        mark.reliable = frame.seq
      }
      mark.seq = frame.seq
      attempt.marks.set(frame.id, mark)
      if (holders.has(attempt.holder)) continue
      holders.add(attempt.holder)
      const bytes = Buffer.from(frame.payload, 'base64')
      let payload: string | Uint8Array
      if (frame.kind === 'text') payload = bytes.toString()
      else payload = new Uint8Array(bytes)
      try {
        attempt.receiver.deliver(payload, { seq: frame.seq, timestamp: frame.timestamp })
      } catch (error) {
        handleCallbackBug(error)
      }
    }
  }

  private finish(lane: Lane, attempts: Attempt[]): void {
    for (const attempt of attempts) {
      const mark = attempt.marks.get(lane.id)
      if ((mark?.reliable ?? 0) !== lane.reliable) attempt.gap()
      attempt.marks.set(lane.id, { seq: lane.seq, reliable: lane.reliable, replay: 0 })
      if (attempt.state() === 'gapped') attempt.ready()
    }
  }
}
