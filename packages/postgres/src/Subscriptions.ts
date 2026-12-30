export { Subscriptions, channel }
export type { Kind }

import type { CommitAccepted, CommitResult } from '@telefunc/room/backend'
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
  type Deferred,
  type OrderingInfo,
} from 'telefunc/__internal'
import { failure, transient, type Connection } from './Connection.js'
import type { Session } from './clients.js'
import { MIN_HISTORY, readPage, starts } from './schema.js'

function channel(...parts: string[]): string {
  return 'tf_' + createHash('sha256').update(JSON.stringify(parts)).digest('hex').slice(0, 48)
}

type Kind = 'text' | 'binary' | 'room'
type Source = {
  channel: string
  endChannel?: string
  wildcard?: boolean
  kind: Kind
  reportGap(): void
}
// Last delivered, last reliable, and the end of replay on this connection, in lane sequence numbers.
type Mark = { seq: number; reliable: number; replay: number; rewound?: true }
type Start = { id: string; channels: string[]; seq: number; reliable: Record<string, number> }
type Lane = { id: string; channels: string[]; seq: number; reliable: number; kind: Kind }
type Message = OrderingInfo & {
  id: string
  kind: Kind
  previous: number
  lossy: boolean
  token: string | null
  payload: string
}
type Page = { lanes: Lane[]; messages: Message[]; more: boolean }

class Attempt extends DriverAttempt {
  // Its incarnation may have ended. Drain through the final commit before closing.
  ending = false
  readonly deliveries = new Map<string, Deferred<void>>()
  deadline = performance.now() + getBroadcastConfig().reconnectTimeout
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
    if (this.ending) return this.end()
    this.transition('ready')
    this.started.resolve()
  }

  away(): void {
    if (this.state() !== 'ready') return
    this.failDeliveries()
    this.deadline = performance.now() + Math.max(MIN_HISTORY, getBroadcastConfig().reconnectTimeout)
    this.transition('away')
  }

  private failDeliveries(): void {
    for (const delivery of this.deliveries.values()) delivery.reject(failure(null, true))
    this.deliveries.clear()
  }

  gap(): void {
    if (this.state() === 'gapped') return
    this.failDeliveries()
    this.source.reportGap()
    this.transition('gapped')
  }

  end(error?: unknown): void {
    if (this.state() === 'closed') return
    this.failDeliveries()
    this.remove()
    this.transition('closed', error)
    if (error) this.started.reject(error)
    else this.started.resolve()
  }

  async unsubscribe(): Promise<void> {
    for (const delivery of this.deliveries.values()) delivery.resolve()
    this.deliveries.clear()
    this.end()
  }
}

class Subscriptions {
  private readonly byChannel = new Map<string, Set<Attempt>>()
  private readonly starting = new Set<Attempt>()
  private readonly listening = new Set<string>()
  private readonly dirty = new Map<string, Set<string>>()
  private syncing = false
  private changed = false
  // A read started on a previous listening connection cannot advance a cursor.
  private generation = 0

  constructor(private readonly connection: Connection) {
    connection.notify = (route, lane) => {
      if (!this.listening.has(route)) return
      if (lane === 'end') {
        for (const attempt of this.all()) {
          if (attempt.source.endChannel === route) attempt.ending = true
        }
        this.schedule(true)
        return
      }
      if (!Number.isSafeInteger(Number(lane)) || String(Number(lane)) !== lane) return
      this.ring(lane, route)
      this.schedule()
    }
    connection.disconnected = () => {
      this.generation++
      this.listening.clear()
      this.dirty.clear()
      for (const attempt of this.all()) attempt.away()
      this.schedule(true)
    }
  }

  subscribe(source: Source, receiver: BackendReceiver, holder: string): DriverAttempt {
    const group = this.byChannel.get(source.channel) ?? new Set<Attempt>()
    this.byChannel.set(source.channel, group)
    const attempt = new Attempt(source, receiver, holder, () => {
      this.starting.delete(attempt)
      group.delete(attempt)
      if (!group.size) this.byChannel.delete(source.channel)
      this.schedule(true)
    })
    group.add(attempt)
    this.starting.add(attempt)
    this.schedule(true)
    return attempt
  }

  private *all(): Generator<Attempt> {
    for (const group of this.byChannel.values()) yield* group
  }

  private *on(channels: Iterable<string>): Generator<Attempt> {
    for (const name of channels) {
      const group = this.byChannel.get(name)
      if (group) yield* group
    }
  }

  /** A local inbox or control commit is handed off once every matching receiver has seen it. */
  async handoff<T extends CommitResult | { kind: 'done'; commit?: CommitAccepted } | { kind: 'conflict' }>(
    route: string,
    send: (token: string) => Promise<T>,
  ): Promise<T> {
    const token = crypto.randomUUID()
    const attempts = [...this.on([route])].filter((attempt) => attempt.state() === 'ready')
    const waits = attempts.map((attempt) => {
      const delivery = createDeferred()
      attempt.deliveries.set(token, delivery)
      return delivery.promise
    })
    const delivery = markHandled(Promise.all(waits).then(() => {}))
    let accepted: CommitAccepted | undefined
    try {
      const result = await send(token)
      if (result.kind === 'accepted') accepted = result
      if (result.kind === 'done') accepted = result.commit
      if (accepted) accepted.delivery = delivery
      return result
    } finally {
      if (!accepted) for (const attempt of attempts) attempt.deliveries.delete(token)
    }
  }

  beforeSend(channels: Set<string>): Promise<void>[] {
    const pending = []
    for (const attempt of this.starting) {
      if (channels.has(attempt.source.channel)) pending.push(attempt.started.promise)
    }
    return pending
  }

  // Multiple notifications for a lane during one read need only one further read.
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
    while (this.changed || this.dirty.size) {
      const changed = this.changed
      this.changed = false
      if (!this.byChannel.size) {
        this.dirty.clear()
        this.connection.disconnect()
        break
      }
      try {
        if (changed) await this.update()
        else await this.drain(this.generation)
        outage = undefined
      } catch (reason) {
        const error = failure(reason)
        this.connection.disconnect()
        if (!transient(error)) {
          for (const attempt of this.all()) attempt.end(error)
          break
        }
        outage ??= new Outage()
        for (const attempt of this.starting) {
          if (performance.now() >= attempt.deadline) attempt.end(error)
        }
        this.changed = true
        if (this.byChannel.size) await sleep(outage.nextDelay())
      }
    }
    this.syncing = false
  }

  private async update(): Promise<void> {
    const session = await this.connection.listen()
    const generation = this.generation
    const pending = [...this.all()].filter((a) => a.ending || a.state() !== 'ready')
    let deadline = Infinity
    for (const attempt of this.starting) deadline = Math.min(deadline, attempt.deadline)
    if (!getBroadcastConfig().reconnectTimeout) deadline = Infinity
    await this.changeChannels(session, deadline)
    if (this.generation !== generation || !pending.length) return
    for (const attempt of pending) attempt.ending = false
    const names = pending.map((a) => a.source.channel)
    const ends = pending.map((a) => a.source.endChannel).filter(Boolean)
    const result = await session.query<{ lanes: Start[]; rooms: Record<string, string> | null }>(
      starts,
      [JSON.stringify(names), JSON.stringify(ends)],
      deadline,
    )
    if (this.generation !== generation) return
    const current = new Set(result.lanes.map((lane) => lane.id))
    const returning = new Set(pending)
    for (const attempt of pending) {
      const end = attempt.source.endChannel
      const state = end && result.rooms?.[end]
      attempt.ending ||= !!end && (!state || (state !== 'open' && attempt.state() === 'establishing'))
      for (const id of attempt.marks.keys()) if (!current.has(id)) attempt.marks.delete(id)
      if (
        attempt.state() === 'away' &&
        performance.now() >= attempt.deadline &&
        (!attempt.marks.size || attempt.source.wildcard)
      ) {
        attempt.gap()
      }
    }
    for (const lane of result.lanes) {
      for (const attempt of this.on(lane.channels)) {
        if (returning.has(attempt)) this.start(attempt, lane)
      }
    }
    for (const attempt of pending) {
      if (!this.starting.delete(attempt)) continue
      returning.delete(attempt)
      attempt.ready()
    }
    if (this.dirty.size) await this.drain(generation)
    if (this.generation !== generation) return
    for (const attempt of returning) {
      attempt.ready()
    }
  }

  private async changeChannels(session: Session, deadline: number): Promise<void> {
    const routes = new Set(this.byChannel.keys())
    for (const { source } of this.all()) {
      if (source.endChannel) routes.add(source.endChannel)
    }
    const commands = []
    for (const route of this.listening) if (!routes.has(route)) commands.push(`unlisten ${route}`)
    for (const route of routes) if (!this.listening.has(route)) commands.push(`listen ${route}`)
    this.listening.clear()
    for (const route of routes) this.listening.add(route)
    if (commands.length) await session.execute(commands.join(';'), [], deadline)
  }

  private start(attempt: Attempt, lane: Start): void {
    const { channel, kind } = attempt.source
    if (attempt.state() === 'establishing') {
      // A holder switching between a track and a wildcard may let the old source go as soon as this one is ready.
      for (const prior of this.on(lane.channels)) {
        if (prior.holder !== attempt.holder || prior.state() !== 'ready' || prior.source.kind !== kind) continue
        const mark = prior.marks.get(lane.id) ?? { seq: 0, reliable: 0, replay: 0 }
        attempt.marks.set(lane.id, { ...mark })
        if (mark.seq < lane.seq) this.ring(lane.id, channel)
        return
      }
      attempt.marks.set(lane.id, { seq: lane.seq, reliable: lane.reliable[kind] ?? 0, replay: 0 })
      return
    }
    const mark = attempt.marks.get(lane.id) ?? { seq: 0, reliable: 0, replay: 0 }
    if (mark.seq > lane.seq) {
      mark.seq = lane.seq
      mark.reliable = lane.reliable[kind] ?? 0
      mark.rewound = true
    }
    if (attempt.state() !== 'ready') mark.replay = lane.seq
    attempt.marks.set(lane.id, mark)
    this.ring(lane.id, channel)
  }

  private async drain(generation: number): Promise<void> {
    const dirty = new Map(this.dirty)
    this.dirty.clear()
    for (;;) {
      const requests = new Map<string, { id: string; kind: Kind; route: string; after_seq: number; replay: number }>()
      for (const [id, channels] of dirty) {
        for (const attempt of this.on(channels)) {
          if (this.starting.has(attempt)) continue
          const { kind } = attempt.source
          const key = id + kind
          const mark = attempt.marks.get(id)
          const previous = requests.get(key)
          const after = mark?.seq ?? 0
          if (!previous || after < previous.after_seq) {
            requests.set(key, { id, kind, route: attempt.source.channel, after_seq: after, replay: mark?.replay ?? 0 })
          }
        }
      }
      if (!requests.size) return
      const page = await this.connection.query<Page>(readPage, [JSON.stringify([...requests.values()])])
      if (generation !== this.generation) return
      const matches = new Map<string, Attempt[]>()
      for (const lane of page.lanes) {
        const attempts = [...this.on(lane.channels)].filter((a) => a.source.kind === lane.kind && !this.starting.has(a))
        matches.set(lane.id + lane.kind, attempts)
      }
      for (const frame of page.messages) this.deliver(frame, matches.get(frame.id + frame.kind) ?? [])
      if (!page.more) {
        for (const lane of page.lanes) this.finish(lane, matches.get(lane.id + lane.kind) ?? [])
        return
      }
    }
  }

  private deliver(frame: Message, attempts: Attempt[]): void {
    const holders = new Set<string>()
    for (const attempt of attempts) {
      const mark = attempt.marks.get(frame.id) ?? { seq: 0, reliable: 0, replay: 0 }
      if (attempt.state() === 'closed' || mark.seq >= frame.seq) continue
      if (mark.reliable !== frame.previous) attempt.gap()
      mark.reliable = frame.seq
      if (frame.lossy) mark.reliable = frame.previous
      mark.seq = frame.seq
      attempt.marks.set(frame.id, mark)
      if (frame.token) {
        attempt.deliveries.get(frame.token)?.resolve()
        attempt.deliveries.delete(frame.token)
      }
      const rewound = mark.rewound
      delete mark.rewound
      if (holders.has(attempt.holder)) continue
      holders.add(attempt.holder)
      const bytes = Buffer.from(frame.payload, 'base64')
      let payload: string | Uint8Array
      if (frame.kind === 'text') payload = bytes.toString()
      else payload = new Uint8Array(bytes)
      try {
        const ordering: OrderingInfo = { seq: frame.seq, timestamp: frame.timestamp }
        if (rewound) ordering.rewound = true
        attempt.receiver.deliver(payload, ordering)
      } catch (error) {
        handleCallbackBug(error)
      }
    }
  }

  private finish(lane: Lane, attempts: Attempt[]): void {
    for (const attempt of attempts) {
      const mark = attempt.marks.get(lane.id)
      if ((mark?.reliable ?? 0) !== lane.reliable) attempt.gap()
      attempt.marks.set(lane.id, { ...mark, seq: lane.seq, reliable: lane.reliable, replay: 0 })
      if (attempt.state() === 'gapped' && !attempt.ending) attempt.ready()
    }
  }
}
