export { Subscriptions, channel }
export type { Kind }

import { createHash } from 'node:crypto'
import {
  createDeferred,
  getBroadcastConfig,
  getOrCreate,
  DriverAttempt,
  handleCallbackBug,
  markHandled,
  Outage,
  RETRY_DELAY_MIN_MS,
  raceTimeout,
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
type LaneCursor = { seq: number; reliable: number; replay: number; rewound?: true }
type Start = { id: string; channels: string[]; seq: number; reliable: Record<string, number> }
type Starts = { lanes: Start[]; rooms: Record<string, string> | null }
type Lane = { id: string; channels: string[]; seq: number; reliable: number; kind: Kind }
type Message = OrderingInfo & {
  id: string
  kind: Kind
  previous: number
  previousOther: number | null
  lossy: boolean
  token: string | null
  payload: string
}
type Page = { lanes: Lane[]; messages: Message[]; more: boolean }

class Attempt extends DriverAttempt {
  // Its incarnation may have ended. Drain through the final commit before closing.
  ending = false
  readonly deliveries = new Map<string, Deferred<void>>()
  deadline: number
  readonly started = createDeferred()
  readonly marks = new Map<string, LaneCursor>()

  constructor(
    readonly source: Source,
    readonly receiver: BackendReceiver,
    readonly holder: string,
    private readonly remove: () => void,
  ) {
    super()
    // Connection setup or a read for another subscription may already be in progress.
    let ms = getBroadcastConfig().reconnectTimeout
    if (source.kind === 'room' && ms) ms = Math.max(1000, ms)
    this.deadline = performance.now() + ms
    if (ms) void markHandled(raceTimeout(this.started.promise, ms, () => this.end(failure(null))))
    else void markHandled(this.started.promise)
  }

  isStarting(): boolean {
    return this.state() === 'establishing'
  }

  ready(): void {
    if (this.ending) return this.end()
    this.transition('ready')
    this.started.resolve()
  }

  /** Its deliveries stay, as their messages can still arrive. */
  away(): void {
    if (this.state() !== 'ready') return
    this.deadline = performance.now() + Math.max(MIN_HISTORY, getBroadcastConfig().reconnectTimeout)
    this.transition('away')
  }

  /** Drops the lanes the database no longer has, and ends with its room. */
  compare(lanes: ReadonlySet<string>, rooms: Starts['rooms']): void {
    const { endChannel, wildcard } = this.source
    if (endChannel) {
      const room = rooms?.[endChannel]
      this.ending ||= !room || (room !== 'open' && this.isStarting())
    }
    for (const id of this.marks.keys()) {
      if (!lanes.has(id)) this.marks.delete(id)
    }
    const expired = this.state() === 'away' && performance.now() >= this.deadline
    if (expired && (wildcard || !this.marks.size)) this.gap()
  }

  private failDeliveries(): void {
    for (const delivery of this.deliveries.values()) delivery.reject(failure(null, 'message'))
    this.deliveries.clear()
  }

  gap(): void {
    if (this.state() === 'gapped' || this.state() === 'closed') return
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
  private listening = new Set<string>()
  private dirty = new Map<string, Set<string>>()
  private syncing = false
  private retry?: Deferred<void>
  private changed = false
  // A read started on a previous listening connection cannot advance a cursor.
  private generation = 0

  constructor(private readonly connection: Connection) {
    connection.notify = (route, lane) => {
      if (!this.listening.has(route)) return
      if (lane === 'end') {
        for (const attempt of this.on()) {
          if (attempt.source.endChannel === route) attempt.ending = true
        }
        this.channelsChanged()
        return
      }
      if (!Number.isSafeInteger(Number(lane)) || String(Number(lane)) !== lane) return
      this.queueRead(lane, route)
      this.schedule()
    }
    connection.disconnected = () => {
      this.generation++
      this.listening.clear()
      this.dirty.clear()
      for (const attempt of this.on()) attempt.away()
      this.channelsChanged()
    }
  }

  subscribe(source: Source, receiver: BackendReceiver, holder: string): DriverAttempt {
    const group = getOrCreate(this.byChannel, source.channel, () => new Set<Attempt>())
    const attempt = new Attempt(source, receiver, holder, () => {
      group.delete(attempt)
      if (!group.size) this.byChannel.delete(source.channel)
      if (!this.byChannel.size) this.retry?.resolve()
      this.channelsChanged()
    })
    group.add(attempt)
    if (source.kind === 'room') this.retry?.resolve()
    this.channelsChanged()
    return attempt
  }

  private *on(channels: Iterable<string> = this.byChannel.keys()): Generator<Attempt> {
    for (const name of channels) {
      const group = this.byChannel.get(name)
      if (group) yield* group
    }
  }

  async handoff<T>(
    route: string,
    send: (token: string) => Promise<T>,
    commit: (result: T) => { delivery?: Promise<void> } | undefined,
  ): Promise<T> {
    const token = crypto.randomUUID()
    // A queued send waits for subscriptions that are still starting.
    const attempts = [...this.on([route])].filter((attempt) => attempt.state() === 'ready' || attempt.isStarting())
    async function wait() {
      const deliveries = attempts.map((attempt) => {
        const delivery = createDeferred()
        attempt.deliveries.set(token, delivery)
        return delivery.promise
      })
      await Promise.all(deliveries)
    }
    const delivery = markHandled(wait())
    let accepted
    try {
      const result = await send(token)
      accepted = commit(result)
      if (accepted) accepted.delivery = delivery
      return result
    } finally {
      if (!accepted) for (const attempt of attempts) attempt.deliveries.delete(token)
    }
  }

  async beforeSend(channels: Iterable<string>): Promise<void> {
    const pending = []
    for (const attempt of this.on(channels)) {
      if (attempt.isStarting()) pending.push(attempt.started.promise)
    }
    await Promise.all(pending)
  }

  // Multiple notifications for a lane during one read need only one further read.
  private queueRead(lane: string, route: string): void {
    getOrCreate(this.dirty, lane, () => new Set<string>()).add(route)
  }

  private channelsChanged(): void {
    this.changed = true
    this.schedule()
  }

  private schedule(): void {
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
          for (const attempt of this.on()) attempt.end(error)
          break
        }
        outage ??= new Outage()
        for (const attempt of this.on()) {
          if (attempt.isStarting() && performance.now() >= attempt.deadline) attempt.end(error)
        }
        this.changed = true
        // Leave time for LISTEN and the start read before the first new subscription expires.
        const left = this.startDeadline(this.on()) - performance.now()
        const delay = Math.min(outage.nextDelay(), Math.max(RETRY_DELAY_MIN_MS, left / 2))
        if (!this.byChannel.size) break
        this.retry = createDeferred()
        // A worker with only a subscription needs a live timer until LISTEN reconnects.
        const timer = setTimeout(this.retry.resolve, delay)
        await this.retry.promise
        clearTimeout(timer)
        this.retry = undefined
      }
    }
    this.syncing = false
  }

  private async update(): Promise<void> {
    const session = await this.connection.listen()
    const generation = this.generation
    const pending = new Set([...this.on()].filter((attempt) => attempt.ending || attempt.state() !== 'ready'))
    const deadline = this.startDeadline(pending)
    await this.changeChannels(session, deadline)
    if (this.generation !== generation || !pending.size) return
    // Keep an end that arrives during the read.
    for (const attempt of pending) attempt.ending = false
    const { lanes, rooms } = await this.readStarts(session, pending, deadline)
    if (this.generation !== generation) return
    const current = new Set(lanes.map((lane) => lane.id))
    for (const attempt of pending) attempt.compare(current, rooms)
    for (const lane of lanes) {
      for (const attempt of this.on(lane.channels)) {
        if (pending.has(attempt)) this.start(attempt, lane)
      }
    }
    for (const attempt of pending) {
      if (!attempt.isStarting()) continue
      pending.delete(attempt)
      attempt.ready()
    }
    if (this.dirty.size) await this.drain(generation)
    if (this.generation !== generation) return
    for (const attempt of pending) {
      if (attempt.state() !== 'ready' || attempt.ending) attempt.ready()
    }
  }

  private startDeadline(attempts: Iterable<Attempt>): number {
    if (!getBroadcastConfig().reconnectTimeout) return Infinity
    let deadline = Infinity
    for (const attempt of attempts) {
      if (attempt.isStarting()) deadline = Math.min(deadline, attempt.deadline)
    }
    return deadline
  }

  private readStarts(session: Session, attempts: ReadonlySet<Attempt>, deadline: number): Promise<Starts> {
    const sources = Array.from(attempts, (attempt) => attempt.source)
    const names = sources.map((source) => source.channel)
    const ends = sources.map((source) => source.endChannel).filter(Boolean)
    return session.query<Starts>(starts, [JSON.stringify(names), JSON.stringify(ends)], deadline)
  }

  private async changeChannels(session: Session, deadline: number): Promise<void> {
    const routes = new Set(this.byChannel.keys())
    for (const { source } of this.on()) {
      if (source.endChannel) routes.add(source.endChannel)
    }
    const commands = [
      ...Array.from(this.listening.difference(routes), (route) => `unlisten ${route}`),
      ...Array.from(routes.difference(this.listening), (route) => `listen ${route}`),
    ]
    this.listening = routes
    if (commands.length) await session.execute(commands.join(';'), [], deadline)
  }

  private start(attempt: Attempt, lane: Start): void {
    const { channel, kind } = attempt.source
    if (attempt.isStarting()) {
      // A wildcard can replace a track as soon as it is ready.
      for (const prior of this.on(lane.channels)) {
        if (prior.holder !== attempt.holder || prior.state() !== 'ready' || prior.source.kind !== kind) continue
        const mark = prior.marks.get(lane.id) ?? { seq: 0, reliable: 0, replay: 0 }
        attempt.marks.set(lane.id, { ...mark })
        if (mark.seq < lane.seq) this.queueRead(lane.id, channel)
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
    this.queueRead(lane.id, channel)
  }

  private async drain(generation: number): Promise<void> {
    const dirty = this.dirty
    this.dirty = new Map()
    for (;;) {
      const requests = this.requests(dirty)
      if (!requests.size) return
      const page = await this.connection.query<Page>(readPage, [JSON.stringify([...requests.values()])])
      if (generation !== this.generation) return
      this.deliverPage(page)
      if (!page.more) return
    }
  }

  private requests(dirty: Map<string, Set<string>>) {
    const requests = new Map<string, { id: string; kind: Kind; route: string; after_seq: number; replay: number }>()
    for (const [id, channels] of dirty) {
      for (const attempt of this.on(channels)) {
        if (attempt.isStarting()) continue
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
    return requests
  }

  private deliverPage(page: Page) {
    const matches = new Map<string, Attempt[]>()
    for (const lane of page.lanes) {
      const attempts = [...this.on(lane.channels)].filter(
        (attempt) => attempt.source.kind === lane.kind && !attempt.isStarting(),
      )
      matches.set(lane.id + lane.kind, attempts)
    }
    for (const frame of page.messages) {
      // A channel listening to both kinds must learn of either gap before its next callback.
      if (frame.previousOther !== null) {
        let other = 'text'
        if (frame.kind === 'text') other = 'binary'
        for (const attempt of matches.get(frame.id + other) ?? []) {
          if ((attempt.marks.get(frame.id)?.reliable ?? 0) < frame.previousOther) attempt.gap()
        }
      }
      this.deliver(frame, matches.get(frame.id + frame.kind) ?? [])
    }
    if (page.more) return
    for (const lane of page.lanes) this.finish(lane, matches.get(lane.id + lane.kind) ?? [])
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
