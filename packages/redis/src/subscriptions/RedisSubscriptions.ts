export { RedisSubscriptions, NO_LONGER_KEPT }
export type { DeliveryFence, Ordering, ReadKept }

import type { BackendReceiver } from 'telefunc/__internal'
import {
  DriverAttempt,
  createDeferred,
  getBroadcastConfig,
  getOrCreate,
  heldFrameBytes,
  markHandled,
  MemoryAccount,
  RETRY_DELAY_MIN_MS,
  RETRY_DELAY_MAX_MS,
  unrefTimer,
  type Deferred,
} from 'telefunc/__internal'
import { assert } from '../assert.js'
import {
  slotOf,
  subscriberNodeCount,
  type FormerMaster,
  type RedisClient,
  type SubscriberSocket,
} from '../connection/ioredis.js'
import { keptMsMax } from '../sending/KeepBudget.js'
import { LaneHistory, replayInOrder, type LaneFrame, type LaneRoute, type Replay } from '../ordering/LaneHistory.js'
import { decodeLaneFrame } from '../ordering/orderingFrame.js'
import type { KeptAfter } from '../commands/commands.js'
import { isSameId } from '../ordering/messageId.js'
import { historyOf, NO_START, type LaneRecord, type LaneStart, type Starts } from '../ordering/orderRecord.js'
import { isLoginRefusal, isRefusal, redisFailure } from '../connection/redisFailure.js'
import type { RedisConnection } from '../connection/RedisConnection.js'

/** A commit's delivery fence: the `token` its frame carries on its lane's channel, `''`
 *  where no local subscription awaits it, and `delivery`, once each armed one saw it. */
type DeliveryFence = { token: string; delivery: Promise<void>; cancel(): void }

/** What a driver's frames carry, and how long its lanes' order lasts. */
type FrameShape = {
  /** The channel carries many binary lanes: each frame leads with its lane key. */
  fanIn: boolean
  /** The source's kinds share one seq: each frame leads with its place
   *  among its kind's publishes. */
  placed: boolean
  /** Its deliveries are strings. */
  text: boolean
  /** A member's lanes' order goes when the member leaves; any other lane's
   *  lasts as long as its room or key. */
  lanesEndWithMembers: boolean
}

/** Each of an attempt's lanes' last commit, by the lane key its frames carry on a fan-in
 *  channel and `''` on another, and the history that says so. For a Room source: `'ended'`
 *  once its room's stored head says its incarnation ended, null once no stored head says
 *  so. `on`: a former master (`followMoves`) to read them from. */
type ReadStarts = (on?: RedisClient) => Promise<Starts | 'ended' | null>

/** How an attempt orders its frames: each a commit, placed on its lane from where
 *  `ReadStarts` reads the lane starts, or, for `'relay'`, a payload alone, published in
 *  no order, so the attempt is ready once subscribed. */
type Ordering = ReadStarts | 'relay'

/** What a lane keeps of its messages after the place `after`, by the lane key its frames carry on a
 *  fan-in channel and `''` on another. */
type ReadKept = (laneKey: string, after: number) => Promise<KeptAfter>

/** Where an attempt's frames arrive, what they carry, how it orders
 *  them, and whom it delivers to. */
type RedisAttemptOptions = {
  broadcastKey?: string
  channel: string
  /** A Room lane's incarnation channel: a message on it means the incarnation was dropped. */
  invalidationChannel: string | null
  frames: FrameShape
  /** On a fan-in channel, the channel of the lane a frame's lane key names: a lane is one
   *  across the channels that carry it. */
  laneChannel: ((laneKey: string) => string) | null
  ordering: Ordering
  /** Null for lanes whose consumer reads or asks again for what it missed. */
  readKept: ReadKept | null
  receiver: BackendReceiver
  /** Messages its lanes missed are gone. */
  reportGap: () => void
  /** The consumer its frames reach on this connection, by name
   *  (`SubscriptionDriver.subscribe`'s). The attempts of one holder share each
   *  lane's order, so a commit two of them carry reaches it once. */
  holder: string
}

/** The subscriber connection; `id` tells work that awaited across a drop that it is stale. */
type SocketState =
  | { phase: 'idle' }
  | { phase: 'waiting'; timer: ReturnType<typeof setTimeout> }
  | { phase: 'connecting'; id: number; socket: SubscriberSocket | null }
  | {
      phase: 'connected'
      id: number
      socket: SubscriberSocket
      subscribed: Set<string>
      pings: ReturnType<typeof setInterval>
      /** A ping is on its way, unanswered. */
      awaitingPong: boolean
    }

type ConnectedSocket = Extract<SocketState, { phase: 'connected' }>

/** What a lane missed that the new subscription can't bring. `gapped`: messages that are gone. `lost`: Redis lost its
 *  data, so nobody knows. */
type Loss = 'gapped' | 'lost'

/** The attempts with one holder, and each lane's order they share. */
class Holder {
  readonly name: string
  attempts = 0
  private readonly lanes = new Map<string, LaneHistory>()

  constructor(name: string) {
    this.name = name
  }

  /** The lane named `channel`, which `route` now carries. */
  joinLane(channel: string, route: LaneRoute): LaneHistory {
    const lane = getOrCreate(this.lanes, channel, () => new LaneHistory())
    lane.routes.add(route)
    return lane
  }

  /** `route` carries the lane no more; it is forgotten once no attempt does. */
  leaveLane(channel: string, lane: LaneHistory, route: LaneRoute): void {
    lane.leave(route)
    if (lane.done && this.lanes.get(channel) === lane) this.lanes.delete(channel)
  }

  /** Frames an attempt that left brought on the lane named `channel`,
   *  which the lane didn't decide yet. */
  adopt(channel: string, frames: LaneFrame[]): void {
    this.lanes.get(channel)?.adopt(frames)
  }
}

const textDecoder = new TextDecoder()

/** What a driver reports of messages its attempt missed and Redis no longer keeps. */
const NO_LONGER_KEPT =
  "messages published while this server's Redis subscription was down are gone: it was down for longer than " +
  '`config.broadcast.reconnectTimeout`, or they passed `maxKeyMemory` or `maxMemory`, or Redis lost them'

// A partition closes no socket, and pub/sub is silent while nothing is
// published, so only a ping can tell.
const SUBSCRIBER_PING_MS = 10_000

/**
 * Redis's only backend-specific subscription edge: one subscriber connection, its
 * channels refcounted across attempts, which Broadcast's and Room's drivers
 * subscribe their sources on. When it drops, every ready attempt is lost; a fresh
 * connection subscribes them again and tells them ready (a Room lane only while
 * its incarnation is still the open head).
 */
class RedisSubscriptions {
  /** Every channel some attempt needs, with the attempts that listen on it. */
  private readonly byChannel = new Map<string, Set<RedisAttempt>>()
  /** Each holder some attempt delivers to, by its name. */
  private readonly holders = new Map<string, Holder>()
  /** The channels some attempt started or stopped needing since the last sync read them. */
  private changedChannels = new Set<string>()
  /** A successful read waits here if the other kind of its key needs a retry. */
  private readonly unconfirmed = new Map<RedisAttempt, Replay | undefined>()
  /** Attempts never ready yet, counted down a microtask after: at 0, no send waits for one. */
  private establishingCount = 0
  private socket: SocketState = { phase: 'idle' }
  private nextId = 0
  private syncing: Promise<void> = Promise.resolve()
  private syncQueued = false
  private reconnectDelay = RETRY_DELAY_MIN_MS
  /** An establishing attempt reports no failure, so the first one of an outage is reported here. */
  private outageReported = false
  /** The subscriber's logins refused in a row, each on the node after the last one's. */
  private refusedLogins = 0
  /** The next try of start reads that failed, the wait before it, and whether
   *  this run of failures was reported. */
  private readRetry: ReturnType<typeof setTimeout> | null = null
  private readRetryDelay = RETRY_DELAY_MIN_MS
  private readFailureReported = false

  constructor(private readonly connection: RedisConnection) {}

  subscribe(options: RedisAttemptOptions): DriverAttempt {
    const holder = getOrCreate(this.holders, options.holder, () => new Holder(options.holder))
    holder.attempts++
    const attempt = new RedisAttempt({ ...options, owner: this, holder })
    void this.countUntilReady(attempt.firstReady)
    for (const channel of attempt.channels) {
      const attempts = this.byChannel.get(channel)
      if (attempts !== undefined) {
        attempts.add(attempt)
      } else {
        this.byChannel.set(channel, new Set([attempt]))
        this.changedChannels.add(channel)
      }
    }
    this.unconfirmed.set(attempt, undefined)
    if (this.socket.phase === 'connected') this.syncChannels()
    else if (this.socket.phase === 'idle') void this.connect()
    return attempt
  }

  /** Counts an attempt as establishing until its `firstReady` settles. */
  private async countUntilReady(firstReady: Promise<void>): Promise<void> {
    this.establishingCount++
    try {
      await firstReady
    } catch {
      // The attempt reports its own failure.
    }
    this.establishingCount--
  }

  /** Whether one of ours was never ready yet. */
  get establishing(): boolean {
    return this.establishingCount > 0
  }

  /** When each of ours on `channel` that was never ready yet is first ready, ends or fails. */
  establishingOn(channel: string): Promise<void>[] {
    const pending: Promise<void>[] = []
    for (const attempt of this.byChannel.get(channel) ?? []) {
      if (attempt.establishing) pending.push(attempt.firstReady)
    }
    return pending
  }

  /** Sends that waited for each of ours on `channels` that was never ready
   *  yet went out before it was. */
  passedBySends(channels: Iterable<string>): void {
    for (const channel of channels) {
      for (const attempt of this.byChannel.get(channel) ?? []) attempt.passedBySends()
    }
  }

  /** Arms a delivery fence on the ready attempts of `channel`, the commit's lane's:
   *  `delivery` settles once each saw the commit. */
  prepareFence(channel: string): DeliveryFence {
    const id = crypto.randomUUID()
    const attempts = [...(this.byChannel.get(channel) ?? [])]
    const armed = attempts.flatMap((attempt) => attempt.prepareFence(id) ?? [])
    let token = ''
    if (armed.length > 0) token = id
    // The subscriber connection can drop before the commit awaiting this delivery returns.
    const delivery = markHandled(Promise.all(armed).then(() => {}))
    const cancel = () => {
      for (const attempt of attempts) attempt.settleFence(id)
    }
    return { token, delivery, cancel }
  }

  /** Forgets an attempt that unsubscribed or ended. */
  detach(attempt: RedisAttempt): void {
    this.unconfirmed.delete(attempt)
    if (--attempt.holder.attempts === 0) this.holders.delete(attempt.holder.name)
    for (const channel of attempt.channels) {
      const attempts = this.byChannel.get(channel)
      attempts?.delete(attempt)
      if (attempts?.size !== 0) continue
      this.byChannel.delete(channel)
      this.changedChannels.add(channel)
    }
    if (this.byChannel.size > 0) return this.syncChannels()
    // Nothing left to deliver to: release the connection until the next
    // attempt, which starts afresh.
    this.disconnect()
    this.outageReported = false
    this.reconnectDelay = RETRY_DELAY_MIN_MS
  }

  private async connect(): Promise<void> {
    const id = ++this.nextId
    const connecting: Extract<SocketState, { phase: 'connecting' }> = {
      phase: 'connecting',
      id,
      socket: null,
    }
    this.socket = connecting
    let socket: SubscriberSocket
    try {
      socket = await this.connection.openSubscriberSocket()
    } catch (error) {
      return this.lostSocket(id, this.failure(error))
    }
    if (!this.isCurrent(id)) return socket.disconnect()
    connecting.socket = socket
    socket.on('messageBuffer', (channel: Buffer, frame: Buffer) => {
      if (this.isCurrent(id)) this.dispatch(channel.toString(), frame)
    })
    let lastError: unknown = new Error('Redis subscriber connection closed')
    socket.on('error', (error: unknown) => {
      lastError = this.failure(error)
    })
    socket.on('close', () => this.lostSocket(id, lastError))
    try {
      await socket.connect()
    } catch (error) {
      return this.lostSocket(id, this.failure(error))
    }
    if (!this.isCurrent(id)) return
    const connected: ConnectedSocket = {
      phase: 'connected',
      id,
      socket,
      subscribed: new Set(),
      pings: unrefTimer(setInterval(() => void this.ping(connected), SUBSCRIBER_PING_MS)),
      awaitingPong: false,
    }
    this.socket = connected
    this.changedChannels = new Set(this.byChannel.keys())
    this.syncChannels()
  }

  /** A ping still unanswered at the next one means the connection went silent. */
  private async ping(connection: ConnectedSocket): Promise<void> {
    if (!this.isCurrent(connection.id)) return
    if (connection.awaitingPong) return this.lost(new Error('Redis subscriber connection went silent'), false)
    connection.awaitingPong = true
    try {
      await connection.socket.ping()
    } catch {
      // A refusal is an answer, and a closed connection reports itself through `close`.
    }
    connection.awaitingPong = false
  }

  /** Moves the subscriptions to a connection of the connection's current
   *  client, as a resume after a loss. */
  reconnect(): void {
    if (this.socket.phase === 'idle') return
    this.loseAll(new Error("Telefunc's Redis backend moved to a client installed with other connection options"))
    this.reconnectDelay = RETRY_DELAY_MIN_MS
    void this.connect()
  }

  /** Cluster slots whose master changed, each with the master it had. A ready attempt on
   *  one goes on, under its key's master now, where it already follows that master's
   *  history or the old master shows it lost nothing (`lostNothing`). Anywhere else the
   *  old master may have accepted what the new one lacks, and the attempt reads where its
   *  key stands again (`reread`). `former` reaches a node. */
  async followMoves(moved: Map<number, string>, former: (node: string) => Promise<FormerMaster | null>): Promise<void> {
    const nodes = new Map<string, Promise<FormerMaster | null>>()
    const follow = async (attempt: RedisAttempt) => {
      const { ordering } = attempt
      // A relay follows no history.
      if (ordering === 'relay') return
      const before = moved.get(slotOf(attempt.channel))
      if (before === undefined) return
      const history = attempt.history
      if (history === null || attempt.state() !== 'ready') return
      const old = await getOrCreate(nodes, before, () => former(before))
      let starts: Starts | null = null
      try {
        starts = await lostNothing({ attempt, readStarts: ordering, old, history })
      } catch {
        // An answer it can't read proves nothing.
      }
      if (starts !== null) return attempt.followHistory(starts.authority)
      this.reread(attempt)
    }
    try {
      await Promise.all([...this.attempts()].map(follow))
    } finally {
      for (const node of nodes.values()) void closeFormerMaster(node)
    }
  }

  /** A ready attempt reads where its key stands and what it missed, on its connection, as
   *  a resume after a cut does. Its fences stay, as their frames can still arrive, and a
   *  failed read is tried again (`retryRead`). */
  reread(attempt: RedisAttempt): void {
    if (attempt.state() !== 'ready') return
    attempt.reread()
    this.unconfirmed.set(attempt, undefined)
    this.syncChannels()
  }

  private loseAll(error: unknown): void {
    this.disconnect()
    for (const attempt of this.attempts()) {
      attempt.lose(error)
      this.unconfirmed.set(attempt, undefined)
    }
  }

  /** The subscriber socket's end, or its opening's, or its first SUBSCRIBE's refusal of
   *  its login: the one place a refusal of the subscriber's login is decided. It stands
   *  once each node the subscriber can sit on refused it in turn, at connect or at the
   *  first command: while a node of a Cluster may still let it in, the next socket goes
   *  there, as after a drop. A login counts as let in once a sync of the channels
   *  succeeds on it, not when its socket connects, which it does before Redis checks the
   *  login where the client has no ready check. */
  private lostSocket(id: number, error: unknown): void {
    if (!this.isCurrent(id)) return
    if (isRefusal(error)) this.refusedLogins++
    else this.refusedLogins = 0
    this.lost(error, this.refusedLogins >= subscriberNodeCount(this.connection.client))
  }

  private lost(error: unknown, stands: boolean): void {
    // A refusal, such as a refused login, stands until an operator changes
    // the password or the ACL: the subscriptions end with it, and the
    // backend doesn't connect again for them.
    if (stands) {
      this.refusedLogins = 0
      this.disconnect()
      for (const attempt of this.attempts()) attempt.fail(error)
      return
    }
    this.loseAll(error)
    // A listener may have released the last attempt, or opened one that is already connecting.
    if (this.byChannel.size === 0 || this.socket.phase !== 'idle') return
    if (!this.outageReported) {
      this.outageReported = true
      console.error(error)
    }
    const timer = unrefTimer(setTimeout(() => void this.connect(), this.reconnectDelay))
    this.socket = { phase: 'waiting', timer }
    this.reconnectDelay = Math.min(this.reconnectDelay * 2, RETRY_DELAY_MAX_MS)
  }

  private disconnect(): void {
    const connection = this.socket
    this.socket = { phase: 'idle' }
    if (connection.phase === 'waiting') clearTimeout(connection.timer)
    else if (connection.phase !== 'idle') connection.socket?.disconnect()
    if (connection.phase === 'connected') clearInterval(connection.pings)
    if (this.readRetry !== null) clearTimeout(this.readRetry)
    this.readRetry = null
  }

  private isCurrent(id: number): boolean {
    const connection = this.socket
    return (connection.phase === 'connecting' || connection.phase === 'connected') && connection.id === id
  }

  /** Serialized: brings the connection's channel set to the attempts' and confirms
   *  what it covers. A sync reads the changed channels when it starts, so one that is
   *  queued already covers any later request. */
  private syncChannels(): void {
    if (this.syncQueued) return
    this.syncQueued = true
    this.syncing = this.syncing.then(() => this.syncQueuedChannels())
  }

  private async syncQueuedChannels(): Promise<void> {
    this.syncQueued = false
    const connection = this.socket
    if (connection.phase !== 'connected') return
    try {
      await this.syncChannelsOnce(connection)
    } catch (error) {
      // The connection dropped, Redis can't serve it now (`BUSY`, `LOADING`), or it
      // refused the login: start over on a fresh one.
      return this.lostSocket(connection.id, this.failure(error))
    }
    // Recovered once the channels are subscribed, not when the socket
    // connects: a SUBSCRIBE Redis can't serve keeps backing off, and a node
    // that refused the login at it counts as refusing.
    this.refusedLogins = 0
    this.reconnectDelay = RETRY_DELAY_MIN_MS
    this.outageReported = false
  }

  private async syncChannelsOnce(connection: ConnectedSocket): Promise<void> {
    const { id, socket, subscribed } = connection
    const changed = this.changedChannels
    this.changedChannels = new Set()
    const stale: string[] = []
    const missing: string[] = []
    for (const channel of changed) {
      const wanted = this.byChannel.has(channel)
      if (wanted && !subscribed.has(channel)) missing.push(channel)
      else if (!wanted && subscribed.has(channel)) stale.push(channel)
    }
    for (const channel of stale) subscribed.delete(channel)
    await Promise.all([
      // With no channels, `unsubscribe()` drops them all.
      stale.length > 0 && socket.unsubscribe(...stale),
      missing.length > 0 && this.subscribeMissing(connection, missing),
    ])
    // After the SUBSCRIBE's acknowledgment: a lane's start read before it
    // would miss a publish between the two.
    if (this.isCurrent(id)) await this.confirmCovered(connection)
  }

  /** Redis refuses a whole SUBSCRIBE over one channel it denies, leaving
   *  the connection as it was: each channel then goes alone, so only a
   *  denied one's attempts fail. A refused login is the node's, not a
   *  channel's: it ends the socket (`lostSocket()`). */
  private async subscribeMissing(connection: ConnectedSocket, channels: string[]): Promise<void> {
    const { id, socket, subscribed } = connection
    try {
      await socket.subscribe(...channels)
    } catch (thrown) {
      const error = this.failure(thrown)
      if (!isRefusal(error) || isLoginRefusal(error)) throw error
      if (!this.isCurrent(id)) return
      if (channels.length > 1) {
        await Promise.all(channels.map((channel) => this.subscribeMissing(connection, [channel])))
      } else {
        const [channel] = channels
        assert(channel !== undefined)
        for (const attempt of [...(this.byChannel.get(channel) ?? [])]) attempt.fail(error)
      }
      return
    }
    if (this.isCurrent(id)) for (const channel of channels) subscribed.add(channel)
  }

  /** Confirms the attempts `subscribed` covers. An attempt made during a
   *  SUBSCRIBE waits for the sync it queued. */
  private async confirmCovered(connection: ConnectedSocket): Promise<void> {
    const groups = new Map<string | RedisAttempt, RedisAttempt[]>()
    for (const attempt of this.unconfirmed.keys()) {
      if (!attempt.awaitsConfirmation()) {
        this.unconfirmed.delete(attempt)
      } else if (attempt.channels.every((channel) => connection.subscribed.has(channel))) {
        let key: string | undefined
        if (attempt.state() === 'away') key = attempt.broadcastKey
        getOrCreate(groups, key ?? attempt, () => []).push(attempt)
      }
    }
    await Promise.all([...groups.values()].map((group) => this.confirmTogether(group, connection)))
  }

  /** Only the kinds of one Broadcast key resuming together wait for one another. */
  private async confirmTogether(group: RedisAttempt[], connection: ConnectedSocket): Promise<void> {
    const read = async (attempt: RedisAttempt) => {
      const ready = this.unconfirmed.get(attempt)
      this.unconfirmed.delete(attempt)
      return ready ?? this.confirm(attempt, connection)
    }
    const results = await Promise.all(group.map(read))
    if (!this.isCurrent(connection.id)) return
    const retry = group.some((attempt) => this.unconfirmed.has(attempt))
    const lanes: Replay[] = []
    for (const [i, attempt] of group.entries()) {
      const ready = results[i]
      if (!ready || !attempt.awaitsConfirmation()) continue
      if (retry) this.unconfirmed.set(attempt, ready)
      else lanes.push(ready)
    }
    replayInOrder(lanes)
  }

  /** Its channels are subscribed on a live connection: ready from where each lane stands
   *  now, unless its incarnation is no longer open. */
  private async confirm(attempt: RedisAttempt, { id, socket }: ConnectedSocket): Promise<Replay | void> {
    const { ordering } = attempt
    if (ordering === 'relay') return attempt.confirmRelays()
    let starts: Starts | 'ended' | null
    let losses = new Map<string, Loss>()
    try {
      starts = await ordering()
      // A resume delivers what the starts count that reached this connection. A frame
      // published just before the read can still be on its way, and the acknowledgment
      // of a repeated SUBSCRIBE comes after it.
      if (attempt.state() === 'away') await socket.subscribe(...attempt.channels)
      if (this.isCurrent(id) && starts !== null) losses = await attempt.catchUp(starts)
    } catch (thrown) {
      if (!this.isCurrent(id)) return
      const error = this.failure(thrown)
      // A refusal stands until an operator changes Redis's ACL or the password. Any
      // other failure (a command-connection error, `READONLY` during a failover,
      // `LOADING`) is tried again, as a drop is: the attempt awaits confirmation
      // meanwhile, and the shared subscriber connection stays.
      if (isRefusal(error)) return attempt.fail(error)
      return this.retryRead(attempt, error)
    }
    if (!this.isCurrent(id)) return
    this.readRetryDelay = RETRY_DELAY_MIN_MS
    this.readFailureReported = false
    if (starts !== null && starts !== 'ended') return attempt.markReady(starts, losses)
    // Ended, as its head says or before it was ready; with no head saying so
    // after a loss, Redis may have lost it.
    if (starts === 'ended' || attempt.establishing) return attempt.end()
    attempt.fail(new Error(`subscribeLane: the incarnation of '${attempt.channel}' is not open`))
  }

  private retryRead(attempt: RedisAttempt, error: unknown): void {
    this.unconfirmed.set(attempt, undefined)
    if (this.readRetry !== null) return
    if (!this.readFailureReported) {
      this.readFailureReported = true
      console.error(error)
    }
    this.readRetry = unrefTimer(
      setTimeout(() => {
        this.readRetry = null
        this.syncChannels()
      }, this.readRetryDelay),
    )
    this.readRetryDelay = Math.min(this.readRetryDelay * 2, RETRY_DELAY_MAX_MS)
  }

  /** What the backend reports of an error of the subscriber connection
   *  (`redisFailure()`): SUBSCRIBE and PING write nothing. */
  private failure(error: unknown): unknown {
    return redisFailure(error, this.connection.client, false)
  }

  private attempts(): Set<RedisAttempt> {
    const all = new Set<RedisAttempt>()
    for (const attempts of this.byChannel.values()) for (const attempt of attempts) all.add(attempt)
    return all
  }

  private dispatch(channel: string, frame: Buffer): void {
    // One that leaves meanwhile is passed over; one that joins holds the
    // frame as early, for its start to order.
    for (const attempt of this.byChannel.get(channel) ?? []) attempt.receive(channel, frame)
  }
}

/** One source on the shared connection: hands each frame to its lane, which decides
 *  it once across the attempts that carry the lane, and delivers what its lane
 *  delivers through it to core's `receiver`. */
class RedisAttempt extends DriverAttempt implements LaneRoute {
  readonly channel: string
  readonly invalidationChannel: string | null
  readonly broadcastKey: string | undefined
  readonly ordering: Ordering
  readonly channels: readonly string[]
  readonly holder: Holder
  private readonly readKept: ReadKept | null
  private readonly reportGap: () => void
  private readonly owner: RedisSubscriptions
  private readonly receiver: BackendReceiver
  private readonly laneChannel: RedisAttemptOptions['laneChannel']
  private readonly fences = new Map<string, Deferred<void>>()
  /** Each lane it carries: an every-track or every-member channel carries many binary
   *  lanes, keyed by lane key; any other channel one lane, keyed `''`. */
  private readonly lanes = new Map<string, LaneHistory>()
  /** The history its last ready start came from, its node's replication id. Null before
   *  its first. */
  history: string | null = null
  /** When it last went from ready to away. */
  private awaySince = 0
  /** The frames that arrived while it awaited confirmation, ordered once
   *  it knows where each lane starts. */
  private early: LaneFrame[] = []
  private earlyMemory: MemoryAccount | undefined
  private earlyOverflow = false
  /** A frame in another form was dropped and reported. */
  private foreignReported = false
  /** Sends that waited for its first ready went out before it: that ready
   *  tells it may have missed some. */
  private passedBySend = false
  /** The relays it delivered, which number them. */
  private relays = 0
  private readonly firstReadiness = createDeferred()
  /** Settles on its first ready or its end. Rejects if it fails before
   *  either, for the sends waiting on it. */
  readonly firstReady: Promise<void> = this.firstReadiness.promise
  private readonly frames: FrameShape

  constructor({
    owner,
    broadcastKey,
    channel,
    invalidationChannel,
    frames,
    laneChannel,
    ordering,
    readKept,
    receiver,
    reportGap,
    holder,
  }: Omit<RedisAttemptOptions, 'holder'> & { owner: RedisSubscriptions; holder: Holder }) {
    super()
    this.owner = owner
    this.broadcastKey = broadcastKey
    this.channel = channel
    this.invalidationChannel = invalidationChannel
    this.frames = frames
    this.laneChannel = laneChannel
    this.ordering = ordering
    this.readKept = readKept
    this.receiver = receiver
    this.reportGap = reportGap
    this.holder = holder
    if (invalidationChannel === null) this.channels = [channel]
    else this.channels = [channel, invalidationChannel]
    // Its first state change ends its establishment: ready, or closed.
    this.onStateChange(() => this.firstReadiness.resolve())
  }

  /** It has never been ready, and hasn't ended. */
  get establishing(): boolean {
    return this.state() === 'establishing'
  }

  async unsubscribe(): Promise<void> {
    if (this.state() === 'closed') return
    this.transition('closed')
    this.forgetFrames()
    for (const token of this.fences.keys()) this.settleFence(token)
    this.owner.detach(this)
  }

  prepareFence(token: string): Promise<void> | null {
    if (this.state() !== 'ready') return null
    const fence = createDeferred()
    this.fences.set(token, fence)
    return fence.promise
  }

  /** Resolves the fence, if the frame carried one: its token arrived, the commit that
   *  armed it was refused, or no receiver is left. */
  settleFence(token: string | null): void {
    if (token === null) return
    this.fences.get(token)?.resolve()
    this.fences.delete(token)
  }

  awaitsConfirmation(): boolean {
    const state = this.state()
    return state === 'establishing' || state === 'away'
  }

  /** Whether its lanes got all that `there`, a former master's starts, holds: each
   *  lane's commit there is one the lane delivered or started at, or the one
   *  `here`, its key's master now, holds too. */
  holds(there: ReadonlyMap<string, LaneStart>, here: ReadonlyMap<string, LaneStart>): boolean {
    for (const [laneKey, start] of there) {
      const now = here.get(laneKey)
      if (now !== undefined && now.place === start.place && isSameId(now.id, start.id)) continue
      if (this.lanes.get(laneKey)?.has(start) !== true) return false
    }
    return true
  }

  /** Sends that waited for its first ready went out before it, if it is still to come. */
  passedBySends(): void {
    if (this.establishing) this.passedBySend = true
  }

  /** `LaneRoute`: a frame its lane can't place, or that comes after a missing one. It reads
   *  where its key stands and what it missed, and the frame waits for that read. */
  forked(frame: LaneFrame): void {
    this.owner.reread(this)
    if (this.awaitsConfirmation()) this.holdEarly({ ...frame, reread: true })
    else this.dropped(frame)
  }

  /** Its key's history goes on under `authority`, the master its key moved to,
   *  where it lost nothing in the move. */
  followHistory(authority: string): void {
    if (this.state() !== 'ready') return
    const now = historyOf(authority)
    this.history = now
    for (const lane of this.lanes.values()) lane.follows = now
  }

  /** After a loss, before it is ready: holds what its lanes missed with the frames that
   *  already reached the new subscription, which `markReady` hands on in their order, each
   *  once. Returns what its lanes missed that it can't bring. `ended`: nothing follows, so it hands on all itself. */
  async catchUp(starts: Starts | 'ended'): Promise<Map<string, Loss>> {
    const losses = new Map<string, Loss>()
    const { readKept } = this
    if (readKept === null || this.state() !== 'away') return losses
    if (starts === 'ended') {
      await this.deliverLast(readKept)
      return losses
    }
    const records = new Map(starts.starts)
    const outlasted = performance.now() - this.awaySince > keptMsMax()
    for (const laneKey of this.lanes.keys()) {
      if (records.has(laneKey)) continue
      // Its order went with Redis's data.
      if (!this.frames.lanesEndWithMembers) records.set(laneKey, NO_START)
      // Its member may have left meanwhile, after messages Redis has dropped since.
      else if (outlasted) losses.set(laneKey, 'gapped')
    }
    const catchUpLane = async (laneKey: string, record: LaneRecord) => {
      const loss = await this.holdMissed(laneKey, record, historyOf(starts.authority), (after) =>
        readKept(laneKey, after),
      )
      if (loss !== null) losses.set(laneKey, loss)
    }
    await Promise.all([...records].map(([laneKey, record]) => catchUpLane(laneKey, record)))
    return losses
  }

  /** Its room closed meanwhile, which took its lanes' records: what Redis still keeps of its lane goes out before it
   *  ends. It can't tell which lanes a channel of many missed, nor what a longer cut did. */
  private async deliverLast(readKept: ReadKept): Promise<void> {
    const outlasted = performance.now() - this.awaySince > getBroadcastConfig().reconnectTimeout
    if (this.frames.fanIn || outlasted) return this.tellGap()
    const lane = this.laneOf('')
    const { before, frames } = await readKept('', lane.place)
    if (this.state() !== 'away') return
    if (before !== null && before.place > lane.place) return this.tellGap()
    const missed = this.framesOf('', frames)
    const last = missed.at(-1)
    if (last === undefined || lane.follows === null) return
    const start = { ...last, reliable: { place: last.place, timestamp: last.info.timestamp } }
    const early = [...this.takeEarly(), ...missed]
    lane.establish(this, { start, early, resuming: true, history: lane.follows })
  }

  private tellGap(): void {
    this.reportGap()
    this.transition('gapped')
  }

  /** Holds what a lane missed that stands at `record` in `history` now. Kept messages after `record` reach
   *  the new subscription. `gone` is the last reliable commit Redis no longer keeps: in the history the lane follows its
   *  place says whether the lane got it, in another one its time does. */
  private async holdMissed(
    laneKey: string,
    record: LaneRecord,
    history: string,
    readKept: (after: number) => Promise<KeptAfter>,
  ): Promise<Loss | null> {
    const lane = this.laneOf(laneKey)
    if (lane.has(record)) return null
    if (record.id.count === 0) return 'lost'
    const read = async (after: number) => {
      const { before, frames } = await readKept(after)
      const kept = this.framesOf(laneKey, frames).filter(({ place }) => place <= record.place)
      return { gone: before ?? record.reliable, kept }
    }
    const { place } = lane
    if (record.place > place) {
      let goesOn = place === 0 || lane.follows === history
      if (goesOn && record.reliable.place <= place) return null
      const { gone, kept } = await read(place)
      const [next] = kept
      if (next?.place === place + 1) goesOn = lane.isAt({ place, id: next.prev })
      if (goesOn) {
        this.holdAll(kept)
        if (gone.place > place) return 'gapped'
        return null
      }
    }
    // Redis took back some of what the lane got: a failover, or a restart with older data or none.
    const { gone, kept } = await read(0)
    const { shared, missed } = lane.missedOf(kept)
    this.holdAll(missed)
    if (shared) return null
    if (gone.timestamp > lane.heardUntil) return 'gapped'
    // Messages of a history that shares nothing with what the lane got.
    if (gone.place === 0 && kept.length > 0) return 'lost'
    return null
  }

  private holdAll(frames: LaneFrame[]): void {
    for (const frame of frames) this.holdEarly(frame)
  }

  private framesOf(laneKey: string, kept: Buffer[]): LaneFrame[] {
    const { placed } = this.frames
    return kept.map((message) => {
      const frame = decodeLaneFrame(message, { fanIn: false, placed }, this)
      assert(frame !== null, 'A message Redis keeps is not in the form Telefunc publishes')
      return { ...frame, lane: laneKey, reread: true }
    })
  }

  /** What its lanes missed as a whole, after a loss. */
  private lossOf(losses: ReadonlyMap<string, Loss>): Loss | null {
    if (this.earlyOverflow) return 'gapped'
    const kinds = new Set(losses.values())
    if (kinds.has('gapped')) return 'gapped'
    if (kinds.has('lost')) return 'lost'
    return null
  }

  /** Its lanes start at `starts`; a lane missing from them has no commit yet. A first
   *  establish promises nothing from before it is ready. After a loss, each lane goes on
   *  from what it delivered, and its consumers are told of `losses` first. */
  *markReady({ authority, starts }: Starts, losses: ReadonlyMap<string, Loss>): Replay {
    if (!this.awaitsConfirmation()) return
    const resuming = this.state() === 'away'
    const now = historyOf(authority)
    this.history = now
    const early = this.takeEarlyByLane()
    const lanes = new Set([...starts.keys(), ...early.keys()])
    if (resuming) this.settleMissingLanes(lanes)
    const kept = this.readKept !== null
    let loss: Loss | null = null
    if (resuming && kept) loss = this.lossOf(losses)
    if (loss !== null || (kept && this.passedBySend)) this.reportGap()
    if (loss !== null) this.transition(loss)
    if (resuming && !kept && this.orderReplaced(starts)) this.transition('gapped')
    this.transition('ready')
    this.passedBySend = false
    this.earlyOverflow = false
    for (const laneKey of lanes) {
      // A consumer may close the lane.
      if (this.state() !== 'ready') return
      const start = starts.get(laneKey)
      yield* this.laneOf(laneKey).replay(this, { start, early: early.get(laneKey) ?? [], resuming, history: now })
    }
  }

  /** Whether a failover put other commits in the places of those a lane delivered. */
  private orderReplaced(starts: Starts['starts']): boolean {
    for (const [laneKey, lane] of this.lanes) {
      const start = starts.get(laneKey)
      if (start !== undefined && start.place <= lane.place && !lane.has(start)) return true
    }
    return false
  }

  /** A relay channel is subscribed again: its consumers ask for what they missed. */
  confirmRelays(): void {
    if (this.awaitsConfirmation()) this.transition('ready')
  }

  /** The lanes it had before it was lost that `lanes` misses. Where lanes end with their
   *  members, such a lane goes, as its member left and Redis dropped its messages; otherwise
   *  its order went with Redis's data, and it joins `lanes`. */
  private settleMissingLanes(lanes: Set<string>): void {
    for (const [laneKey, lane] of this.lanes) {
      if (lanes.has(laneKey)) continue
      if (!this.frames.lanesEndWithMembers) {
        lanes.add(laneKey)
        continue
      }
      this.holder.leaveLane(this.laneName(laneKey), lane, this)
      this.lanes.delete(laneKey)
    }
  }

  fail(error: unknown): void {
    if (this.state() === 'closed') return
    // Only a refusal fails the sends waiting on it: a closed incarnation says nothing
    // of them, and `closed` ends their wait.
    if (isRefusal(error)) this.firstReadiness.reject(error)
    this.close(error)
    this.transition('closed', error)
  }

  /** Its connection dropped: what its lanes wait for can't arrive, and the
   *  commits awaiting its fences see `error`. */
  lose(error: unknown): void {
    this.takeEarly()
    if (this.state() !== 'ready') return
    for (const lane of this.lanes.values()) lane.dropParked()
    this.rejectFences(error)
    this.goAway()
  }

  /** It reads where its key stands again, on the connection it has: what
   *  arrives meanwhile waits for that read. */
  reread(): void {
    this.goAway()
  }

  private goAway(): void {
    this.awaySince = performance.now()
    this.transition('away')
  }

  receive(channel: string, message: Buffer): void {
    if (channel === this.invalidationChannel) {
      // Away, it first brings what it missed.
      if (this.state() !== 'away' || this.readKept === null) this.end()
      return
    }
    if (this.ordering === 'relay') return this.relay(message)
    if (this.state() === 'closed') return
    const frame = decodeLaneFrame(message, this.frames, this)
    if (frame === null) return this.dropForeign()
    if (this.state() !== 'ready') return this.holdEarly(frame)
    this.laneOf(frame.lane).offer(frame)
  }

  /** A relay goes on as it arrives while ready: no start orders it, and
   *  its seq only counts the relays. */
  private relay(message: Buffer): void {
    if (this.state() !== 'ready') return
    this.relays++
    const info = { seq: this.relays, timestamp: Date.now() }
    try {
      this.receiver.deliver(Uint8Array.from(message), info)
    } catch (error) {
      console.error(error)
    }
  }

  private holdEarly(frame: LaneFrame): void {
    if (this.earlyOverflow) return this.dropped(frame)
    const memory = (this.earlyMemory ??= new MemoryAccount())
    const bytes = heldFrameBytes(frame.payload.byteLength + frame.lane.length * 2)
    if (!memory.tryHold(bytes)) {
      this.earlyOverflow = true
      for (const queued of this.takeEarly()) this.dropped(queued)
      return this.dropped(frame)
    }
    // A Redis parser's payload can be a view of a larger socket read.
    this.early.push({ ...frame, payload: Uint8Array.from(frame.payload) })
  }

  private takeEarly(): LaneFrame[] {
    const frames = this.early
    this.early = []
    this.earlyMemory?.release()
    this.earlyMemory = undefined
    return frames
  }

  /** `takeEarly()`'s frames by lane, each lane's in the order they came. */
  private takeEarlyByLane(): Map<string, LaneFrame[]> {
    const byLane = new Map<string, LaneFrame[]>()
    for (const frame of this.takeEarly()) getOrCreate(byLane, frame.lane, () => []).push(frame)
    return byLane
  }

  /** `LaneRoute`: a frame its lane delivers. */
  deliver({ payload, info, token }: LaneFrame, rewound: boolean): void {
    try {
      if (this.state() === 'closed') return
      let delivered: string | Uint8Array
      if (this.frames.text) delivered = textDecoder.decode(payload)
      else delivered = Uint8Array.from(payload)
      if (rewound) this.receiver.deliver(delivered, { ...info, rewound })
      else this.receiver.deliver(delivered, info)
    } catch (error) {
      // Thrown back into the socket's read, it would reach neither the attempts
      // beside this one nor anyone's handler.
      console.error(error)
    } finally {
      this.settleFence(token)
    }
  }

  /** `LaneRoute`: a frame its lane drops. */
  dropped({ token }: LaneFrame): void {
    this.settleFence(token)
  }

  /** Its incarnation was dropped: closed on purpose, with no reason. */
  end(): void {
    if (this.state() === 'closed') return
    this.close(new Error(`Redis incarnation of '${this.channel}' was dropped`))
    this.transition('closed')
  }

  /** Over for good: the commits awaiting its fences see `reason`. Its
   *  consumers are told after, by `closed`. */
  private close(reason: unknown): void {
    this.forgetFrames()
    this.rejectFences(reason)
    this.owner.detach(this)
  }

  /** The lane a frame's lane key names, which it carries from now on. */
  private laneOf(laneKey: string): LaneHistory {
    return getOrCreate(this.lanes, laneKey, () => this.holder.joinLane(this.laneName(laneKey), this))
  }

  private laneName(laneKey: string): string {
    if (this.laneChannel === null) return this.channel
    return this.laneChannel(laneKey)
  }

  /** A frame in a form Telefunc's scripts don't write, from another client
   *  publishing to the channel: reported once. */
  private dropForeign(): void {
    if (this.foreignReported) return
    this.foreignReported = true
    console.error(
      new Error(
        `Telefunc's Redis backend dropped a message on ${this.channel} that isn't in the form Telefunc publishes: a ` +
          'client other than Telefunc published to its channel',
      ),
    )
  }

  private forgetFrames(): void {
    const early = this.takeEarlyByLane()
    for (const [laneKey, lane] of this.lanes) {
      this.holder.leaveLane(this.laneName(laneKey), lane, this)
    }
    this.lanes.clear()
    // What it brought and its lanes didn't decide yet stays theirs, where
    // another attempt carries them.
    for (const [laneKey, frames] of early) this.holder.adopt(this.laneName(laneKey), frames)
  }

  private rejectFences(error: unknown): void {
    for (const fence of this.fences.values()) fence.reject(error)
    this.fences.clear()
  }
}

/** Closes the connection `node` opened to a former master, if it opened one. */
async function closeFormerMaster(node: Promise<FormerMaster | null>): Promise<void> {
  const former = await node
  former?.close()
}

/** An attempt whose slot moved from the master `old`, null where that one isn't reached. */
type MasterMove = {
  attempt: RedisAttempt
  readStarts: ReadStarts
  old: FormerMaster | null
  history: string
}

/** The starts of `attempt`'s key's master now (`readStarts`), where the attempt follows
 *  that master's history already, or `old`, the master its slot had, shows that it lost
 *  nothing of `history`, its own, in the move; else null. It lost nothing where `old`
 *  gave the slot away by resharding, as master of that history (the slot took its keys,
 *  and the bus delivers); where it rejoined the new master by a partial resync, which
 *  Redis grants only to a node with nothing the new master lacks; and where, not yet
 *  resynced, each lane got all its record holds there. */
async function lostNothing({ attempt, readStarts, old, history }: MasterMove): Promise<Starts | null> {
  const here = await readStarts()
  if (here === null || here === 'ended') return null
  if (historyOf(here.authority) === history) return here
  if (old === null) return null
  if (old.master) {
    // One that still serves the slot may yet accept what the new master lacks.
    if (old.history !== history || (await old.serves(attempt.channel)) !== false) return null
    return here
  }
  if (old.previous === history) return here
  if (old.history !== history) return null
  const replica = await old.replicaReader()
  if (replica === null) return null
  const there = await readStarts(replica)
  if (there === null || there === 'ended' || historyOf(there.authority) !== history) return null
  if (!attempt.holds(there.starts, here.starts)) return null
  return here
}
