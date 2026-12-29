export { RedisRoomDriver }

import type { BackendReceiver, DriverAttempt } from 'telefunc/__internal'
import { BackendCall, createDeferred, markHandled, type BackendError } from 'telefunc/__internal'
import type {
  CellCounter,
  CellsExchange,
  CellsExchangeResult,
  CommitAccepted,
  CommitResult,
  HeadExchangeResult,
  HeadExpectation,
  HeadNext,
  LaneId,
  JoinOperationOptions,
  OperationArgs,
  OperationName,
  OperationOf,
  OperationOptions,
  OperationResult,
  OperationValue,
  OperationWrites,
  RoomDriver,
  SteppedMessage,
  RoomHead,
  RoomOperation,
  CellSelector,
  CellsBeside,
  CellsRead,
  CheckIn,
  CheckedIn,
  CommitOptions,
  ExpiringCellsRead,
  CommitTarget,
  RetainedFrame,
  RetainedOf,
  DirectoryEntry,
  DirectoryPage,
  RoomPlaneKit,
  RoomSubscriptionSource,
  StaleIncarnation,
} from '@telefunc/room/backend'
import { decodeRetainedFrame } from './orderingFrame.js'
import { addressOf, isCluster, type RedisClient } from './ioredis.js'
import { isAway, notRun, staleStart } from './redisFailure.js'
import type { Keep } from './KeepBudget.js'
import {
  channelKey,
  directoryIndexKey,
  directoryTagsKey,
  headKey,
  incarnationInvalidationChannel,
  incarnationKeysKey,
  keptKeys,
  laneOrder,
  memberOrderKey,
  retainedKey,
  retainedLanesKey,
  retainedOfKey,
  retainedOfTrackKey,
  commitRoute,
  type CommitChannels,
  type CommitRoute,
} from './keys.js'
import { LANE_PAGE_SIZE, REDIS_COMMANDS, assertCommittable, type CommitInput } from './commands.js'
import { decodeLaneOrder, laneWhere, type LaneRecord, type StartRead, type Starts } from './orderRecord.js'
import { assert } from './assert.js'
import { OutgoingMessage } from './messageId.js'
import type { RedisConnection } from './RedisConnection.js'
import { NO_LONGER_KEPT, type DeliveryFence, type Ordering, type ReadKept } from './RedisSubscriptions.js'
import { RAW_COMMANDS } from './rawCommands.js'
import type { KeptMessage, SendPlace } from './WaitingSends.js'

/** A member an operation drops, with the lanes its order hash had and the
 *  binary lanes it retained when read. */
type DroppedMember = { member: string; lanes: string[]; retained: string[] }
/** A plan run over what it read: its value and writes, each cell's version as read (''
 *  while absent), and the members it drops as read. */
type PlannedOperation<Value> = {
  value: Value
  writes: OperationWrites
  reads: ReadonlyMap<string, string>
  members: DroppedMember[]
}

type RedisRoomDriverOptions = { connection: RedisConnection; kit: RoomPlaneKit }

/** Room's driver on a Redis backend: its store and lanes on `connection`,
 *  keyed and paged by Room's `kit`. */
class RedisRoomDriver implements RoomDriver {
  private readonly connection: RedisConnection
  private readonly kit: RoomPlaneKit
  /** A Cluster's last commit per lane, by the lane's channel: once it is answered, why Redis was away, if it was. */
  private readonly laneTurns = new Map<string, Promise<BackendError | null>>()
  /** Each room's last operation that lost twice, by incarnation: settled once it is done. */
  private readonly retries = new Map<string, Promise<void>>()

  constructor({ connection, kit }: RedisRoomDriverOptions) {
    this.connection = connection
    this.kit = kit
  }

  readHead(roomId: string): Promise<RoomHead | null> {
    return this.connection.run(REDIS_COMMANDS.readHead, roomId)
  }

  compareExchangeHead(roomId: string, expected: HeadExpectation, next: HeadNext): Promise<HeadExchangeResult> {
    return this.connection.run(REDIS_COMMANDS.headExchange, { roomId, expected, next })
  }

  checkIn(roomId: string, inc: string, request: CheckIn): Promise<CheckedIn> {
    const laneKey = this.kit.encodeLaneKey(this.kit.OPERATION_COMMIT_LANE)
    return this.connection.run(REDIS_COMMANDS.checkIn, { roomId, inc, laneKey, request })
  }

  readCells(roomId: string, inc: string, sel: CellSelector): Promise<CellsRead> {
    return this.connection.run(REDIS_COMMANDS.readCells, {
      roomId,
      inc,
      sel: this.kit.cellSelection(sel),
    })
  }

  async *readCellPages(
    roomId: string,
    inc: string,
    cellPrefix: string,
    beside?: CellsBeside,
  ): AsyncGenerator<CellsRead> {
    let after: string | undefined
    do {
      const page = await this.connection.run(REDIS_COMMANDS.readCellPage, {
        roomId,
        inc,
        cellPrefix,
        after,
        pageSize: this.kit.CELL_PAGE_SIZE,
        beside,
      })
      yield page
      if (page.kind === 'stale-incarnation') return
      after = page.after
    } while (after !== undefined)
  }

  readExpiringCells(roomId: string, inc: string, keys: readonly string[]): Promise<ExpiringCellsRead> {
    return this.connection.run(REDIS_COMMANDS.readExpiringCells, { roomId, inc, keys })
  }

  compareExchangeCells(roomId: string, inc: string, exchange: CellsExchange): Promise<CellsExchangeResult> {
    return this.connection.run(REDIS_COMMANDS.cellsExchange, { roomId, inc, exchange })
  }

  /** This process plans the operation over the cells it reads, and one script applies the
   *  plan while those cells are as read. A leave, for example:
   *  1. The plan runs with no cell read yet. It asks for the member's record, which reads
   *     as absent, so this run returns early, and its result is dropped.
   *  2. One round trip reads the record, its version and the authority's time.
   *  3. The plan runs again over them. It asks for no cell it hadn't read, so
   *     planning ends, with the record's deletes, the hold counts, the departing
   *     record and the leave event recorded.
   *  4. The plan drops the member's lanes, so one round trip reads its
   *     lane orders and retained frames.
   *  5. One script checks that the record is still at the version read and the lanes as
   *     counted, then applies every write and the commit (`OPERATION_LUA`). If one
   *     changed meanwhile, the operation starts again at 1.
   *  So a leave takes three round trips. A plan whose reads depend on what
   *  it read takes one more per step. */
  async runOperation<N extends OperationName>(
    roomId: string,
    inc: string,
    operation: OperationOf<N>,
    args: OperationArgs[N],
    options?: OperationOptions,
  ): Promise<OperationResult<OperationValue[N]>> {
    await this.kit.beforeOperation(options)
    return this.operate(roomId, inc, operation, args)
  }

  async runJoin(
    roomId: string,
    inc: string,
    join: OperationOf<'join'>,
    args: OperationArgs['join'],
    options: JoinOperationOptions,
  ): Promise<OperationResult<OperationValue['join']>> {
    await this.kit.beforeOperation(options)
    return this.operate(roomId, inc, join, args)
  }

  /** Tries `operation` until it applies over the cells it read, or its incarnation is gone.
   *  One that lost to another write twice goes on once those of its room that did before it
   *  here are done, so that they don't make each other lose again. Many lose once only, as a
   *  server's first joins do to the one that writes its lease. */
  private async operate<Args, Value>(
    roomId: string,
    inc: string,
    operation: RoomOperation<string, Args, Value>,
    args: Args,
  ): Promise<OperationResult<Value>> {
    for (let tries = 0; tries < 2; tries++) {
      const result = await this.tryOperation(roomId, inc, operation, args)
      if (result !== null) return result
    }
    const previous = this.retries.get(inc)
    const turn = createDeferred()
    this.retries.set(inc, turn.promise)
    try {
      await previous
      for (;;) {
        const result = await this.tryOperation(roomId, inc, operation, args)
        if (result !== null) return result
      }
    } finally {
      if (this.retries.get(inc) === turn.promise) this.retries.delete(inc)
      turn.resolve()
    }
  }

  /** Null where another write changed a cell `operation` read before it applied. */
  private async tryOperation<Args, Value>(
    roomId: string,
    inc: string,
    operation: RoomOperation<string, Args, Value>,
    args: Args,
  ): Promise<OperationResult<Value> | null> {
    const planned = await this.planOperation(roomId, inc, operation, args)
    if (planned === null) return { kind: 'stale-incarnation' }
    const outcome = await this.applyOperation(roomId, inc, planned)
    if (outcome.kind === 'conflict') return null
    if (outcome.kind === 'stale-incarnation') return outcome
    const done: OperationResult<Value> = {
      kind: 'done',
      value: planned.value,
      counters: outcome.counters,
    }
    if (outcome.commit !== undefined) done.commit = outcome.commit
    return done
  }

  /** Runs the plan until a run asks for no cell it hadn't read. In each run a cell not
   *  read yet reads as absent; the cells a run missed are read together before the next.
   *  Null once the incarnation is not readable. */
  private async planOperation<Args, Value>(
    roomId: string,
    inc: string,
    operation: RoomOperation<string, Args, Value>,
    args: Args,
  ): Promise<PlannedOperation<Value> | null> {
    const cells = new Map<string, Uint8Array | undefined>()
    const lapsed = new Set<string>()
    const reads = new Map<string, string>()
    let now: number | null = null
    for (;;) {
      const missing = new Set<string>()
      const recorded = this.kit.recordOperation(operation, args, {
        now: now ?? 0,
        cell: (key) => {
          if (!reads.has(key)) missing.add(key)
          return cells.get(key)
        },
        lapsed: (key) => {
          if (!reads.has(key)) missing.add(key)
          return lapsed.has(key)
        },
      })
      if (now !== null && missing.size === 0) {
        const members = await Promise.all(
          recorded.writes.members.map((member) => this.memberLanes(roomId, inc, member)),
        )
        return { ...recorded, reads, members }
      }
      const read = await this.readCells(roomId, inc, { keys: [...missing] })
      if (read.kind === 'stale-incarnation') return null
      now = read.now
      for (const key of missing) {
        cells.set(key, read.cells.get(key))
        if (read.lapsed.has(key)) lapsed.add(key)
        reads.set(key, read.versions.get(key) ?? '')
      }
    }
  }

  /** The lanes in `member`'s order hash and its retained binary lanes, which its drop removes. */
  private async memberLanes(roomId: string, inc: string, member: string): Promise<DroppedMember> {
    const { prefix } = this.connection
    const [lanes, retained] = await Promise.all([
      this.connection.send(RAW_COMMANDS.hkeys, memberOrderKey(prefix, roomId, inc, member)),
      this.connection.send(RAW_COMMANDS.smembers, retainedOfKey(prefix, roomId, inc, member)),
    ])
    return { member, lanes, retained }
  }

  private async applyOperation<Value>(
    roomId: string,
    inc: string,
    { writes, reads, members }: PlannedOperation<Value>,
  ): Promise<
    | { kind: 'conflict' }
    | StaleIncarnation
    | { kind: 'done'; counters: Map<string, CellCounter>; commit?: CommitAccepted }
  > {
    const input = { roomId, inc, writes, reads, members, kit: this.kit }
    if (writes.commit === null) {
      const outcome = await this.connection.run(REDIS_COMMANDS.operation, { ...input, commit: null })
      if (outcome.kind !== 'done') return outcome
      return { kind: 'done', counters: outcome.counters }
    }
    const lane = this.kit.OPERATION_COMMIT_LANE
    const { laneKey, channels } = commitRoute(this.connection.prefix, { roomId, inc, lane }, this.kit)
    const payload = Buffer.from(writes.commit)
    const message = new OutgoingMessage()
    const operate = async () => {
      const fence = this.connection.subscriptions.prepareFence(channels.lane)
      const commit = { laneKey, channels, payload, message, fenceToken: fence.token }
      const run = () => this.connection.run(REDIS_COMMANDS.operation, { ...input, commit })
      try {
        return { fence, outcome: await this.inLaneTurn(channels.lane, run) }
      } catch (error) {
        fence.cancel()
        throw error
      }
    }
    const { fence, outcome } = await this.connection.sends.send({
      place: () => commitSendPlace(channels),
      bytes: () => payload.byteLength,
      outlastsOutage: false,
      message,
      kept: null,
      run: operate,
    })
    if (outcome.kind !== 'done') {
      fence.cancel()
      return outcome
    }
    assert(outcome.commit !== null)
    return { kind: 'done', counters: outcome.counters, commit: fencedCommit(outcome.commit, fence) }
  }

  commitLane(target: CommitTarget, payload: Uint8Array, opts?: CommitOptions): Promise<CommitResult> {
    const { connection } = this
    const route = commitRoute(connection.prefix, target, this.kit)
    const { laneKey, channels } = route
    const owned = Buffer.from(payload)
    const message = new OutgoingMessage()
    const outlastsOutage = isMessageLane(target.lane) && opts?.lossy !== true
    let keep: Keep | null = null
    if (outlastsOutage) keep = connection.kept.keep(owned.byteLength)
    const run = () => {
      return this.inLaneTurn(channels.lane, () =>
        this.sendCommit(target, route, { payload: owned, message, keep }, opts),
      )
    }
    // A close commits under its lease, which would lapse before the wait ends.
    if (opts?.closingLease !== undefined) return run()
    let kept: KeptMessage<CommitResult> | null = null
    if (keep !== null && keep.listBytes > 0) {
      kept = {
        lane: () => ({
          kind: 'room',
          order: laneOrder(connection.prefix, target, laneKey).key,
          kept: keptKeys(connection.prefix, target.roomId, target.inc, laneKey),
        }),
        answer: ({ seq, timestamp }) => ({ kind: 'accepted', seq, timestamp }),
      }
    }
    return connection.sends.send({
      place: () => commitSendPlace(channels),
      bytes: () => owned.byteLength,
      outlastsOutage,
      run,
      message,
      kept,
    })
  }

  async sendAfterStep<Done, Sent>(roomId: string, message: SteppedMessage<Done, Sent>): Promise<Sent> {
    const queue = headKey(this.connection.prefix, roomId)
    const { sending } = await this.connection.sends.send({
      place: () => ({ queue, channels: [], failsOn: [] }),
      bytes: message.bytes,
      outlastsOutage: true,
      // Each starts as its step is answered, so they keep the steps' order.
      run: async () => ({ sending: markHandled(message.send(await message.step())) }),
      message: null,
      kept: null,
    })
    return await sending
  }

  /** A delivered payload is published, and a stored one is also committed,
   *  so both meet the commit's rule: a stored one is kept in a value of its
   *  own, which Redis takes far larger. */
  assertCommittable(lane: LaneId, payload: Uint8Array): void {
    assertCommittable({ lane, payload, kit: this.kit })
  }

  /** A plain PUBLISH on the presence lane's channel: no script, no key. */
  async relay(roomId: string, inc: string, payload: Uint8Array): Promise<void> {
    const laneKey = this.kit.encodeLaneKey({ kind: 'presence' })
    const channel = channelKey(this.connection.prefix, roomId, inc, laneKey)
    await this.connection.send(RAW_COMMANDS.publish, channel, Buffer.from(payload))
  }

  subscribe(source: RoomSubscriptionSource, receiver: BackendReceiver, holder: string): DriverAttempt {
    const { prefix } = this.connection
    const { kind } = source.lane
    const fanIn = kind === 'binary-all' || kind === 'binary-track'
    const { roomId, inc } = source
    let laneChannel: ((laneKey: string) => string) | null = null
    if (fanIn) laneChannel = (laneKey) => channelKey(prefix, roomId, inc, laneKey)
    let ordering: Ordering = (on) => this.readStarts(source, on)
    if (kind === 'presence') ordering = 'relay'
    let readKept: ReadKept | null = null
    if (isMessageLane(source.lane)) readKept = (laneKey, after) => this.readKept(source, laneKey, after)
    return this.connection.subscriptions.subscribe({
      channel: channelKey(prefix, source.roomId, source.inc, this.kit.encodeLaneKey(source.lane)),
      invalidationChannel: incarnationInvalidationChannel(prefix, source.roomId, source.inc),
      frames: {
        fanIn,
        placed: false,
        text: false,
        lanesEndWithMembers: fanIn || kind === 'inbox' || kind === 'binary',
      },
      laneChannel,
      ordering,
      readKept,
      receiver,
      reportGap: () => this.kit.reportLaneLost(source.roomId, source.lane, NO_LONGER_KEPT),
      holder,
    })
  }

  /** Each of the source's lanes' last commit, read once its SUBSCRIBE is
   *  acknowledged, by the lane key its frames carry on a fan-in channel and `''`
   *  on another; `'ended'` once the room's stored head says the source's
   *  incarnation ended (closed, lapsed or replaced), null once no stored head says
   *  so. `on`: a former master to read them from. */
  private readStarts(source: RoomSubscriptionSource, on?: RedisClient): Promise<Starts | 'ended' | null> {
    const { roomId, inc, lane } = source
    if (lane.kind === 'binary-all') return this.memberLaneStarts(roomId, inc, lane.member, on)
    if (lane.kind === 'binary-track') return this.trackLaneStarts(roomId, inc, lane.track, on)
    const laneKey = this.kit.encodeLaneKey(lane)
    return this.connection.run(REDIS_COMMANDS.laneStart, { ...source, laneKey }, on)
  }

  /** On a fan-in channel, of the lane `fanInKey` names; on another, of the source's own. */
  private readKept({ roomId, inc, lane }: RoomSubscriptionSource, fanInKey: string, after: number) {
    let laneKey = fanInKey
    if (laneKey === '') laneKey = this.kit.encodeLaneKey(lane)
    const keys = keptKeys(this.connection.prefix, roomId, inc, laneKey)
    return this.connection.run(REDIS_COMMANDS.keptAfter, { keys, after })
  }

  /** A fan-in start reads page by page: every page from the history of the
   *  first, or it is read again. */
  private sameAuthority(first: string | null, read: StartRead<unknown>): string {
    if (first !== null && read.authority !== first) {
      throw staleStart(addressOf(this.connection.client))
    }
    return read.authority
  }

  /** A Cluster re-sends a command Redis refused with TRYAGAIN (its slot migrating) or
   *  CLUSTERDOWN (a failover) after a delay, so a later commit on the lane could land
   *  first: each is sent once the one before it on its `laneChannel` was answered, and not
   *  at all where that one found Redis away. */
  private inLaneTurn<T>(laneChannel: string, commit: () => Promise<T>): Promise<T> {
    if (!isCluster(this.connection.client)) return commit()
    const previous = this.laneTurns.get(laneChannel)
    let committing: Promise<T>
    if (previous === undefined) committing = commit()
    else committing = afterLaneTurn(previous, commit)
    const release = (error: unknown) => {
      if (this.laneTurns.get(laneChannel) === turn) this.laneTurns.delete(laneChannel)
      if (isAway(error)) return error
      return null
    }
    const turn: Promise<BackendError | null> = committing.then(() => release(null), release)
    this.laneTurns.set(laneChannel, turn)
    return committing
  }

  private async sendCommit(
    target: CommitTarget,
    route: CommitRoute,
    message: Pick<CommitInput, 'payload' | 'message' | 'keep'>,
    opts: CommitOptions | undefined,
  ): Promise<CommitResult> {
    const { roomId, inc, lane } = target
    const { laneKey, channels } = route
    let fence: DeliveryFence | null = null
    if (lane.kind === 'inbox' || lane.kind === 'control') {
      fence = this.connection.subscriptions.prepareFence(channels.lane)
    }
    let reply
    try {
      reply = await this.connection.run(REDIS_COMMANDS.commit, {
        roomId,
        inc,
        lane,
        laneKey,
        channels,
        ...message,
        retain: opts?.retain === true,
        owner: opts?.owner,
        closingLease: opts?.closingLease,
        required: opts?.required,
        fenceToken: fence?.token ?? '',
        kit: this.kit,
      })
    } catch (error) {
      fence?.cancel()
      throw error
    }
    if (reply.kind === 'accepted') return fencedCommit(reply, fence)
    fence?.cancel()
    return reply
  }

  async readLaneOrder(roomId: string, inc: string, lane: LaneId): Promise<{ seq: number } | null> {
    const laneKey = this.kit.encodeLaneKey(lane)
    const { prefix } = this.connection
    const { key, field } = laneOrder(prefix, { roomId, inc, lane }, laneKey)
    let record: Buffer | null
    if (field === null) record = await this.connection.send(RAW_COMMANDS.getBytes, key)
    else record = await this.connection.send(RAW_COMMANDS.hgetBytes, key, field)
    if (record === null) return null
    return { seq: decodeLaneOrder(record, laneWhere(roomId, laneKey)).place }
  }

  async readRetained(roomId: string, inc: string, lane: LaneId): Promise<RetainedFrame | null> {
    const frame = await this.connection.send(
      RAW_COMMANDS.getBytes,
      retainedKey(this.connection.prefix, roomId, inc, this.kit.encodeLaneKey(lane)),
    )
    if (frame === null) return null
    const decoded = decodeRetainedFrame(frame)
    assert(decoded !== null, 'A retained frame is not an ordering frame')
    return {
      payload: Uint8Array.from(decoded.payload),
      seq: decoded.info.seq,
      timestamp: decoded.info.timestamp,
    }
  }

  async listRetained(roomId: string, inc: string, of?: RetainedOf): Promise<LaneId[]> {
    const { prefix } = this.connection
    let index = retainedLanesKey(prefix, roomId, inc)
    if (of !== undefined) {
      const selection = this.kit.retainedSelection(of)
      if (selection.kind === 'binary-all') index = retainedOfKey(prefix, roomId, inc, selection.member)
      else index = retainedOfTrackKey(prefix, roomId, inc, selection.track)
    }
    const laneKeys = await this.connection.send(RAW_COMMANDS.smembers, index)
    return laneKeys.map((laneKey) => this.kit.decodeLaneKey(laneKey))
  }

  /** Each page, and the manifest last, goes only while no live head names the
   *  incarnation: where one does, the drop stops there. An incarnation no head names gets
   *  no commit, so nothing adds to its manifest while it is paged. */
  async dropIncarnation(roomId: string, inc: string): Promise<void> {
    const manifest = incarnationKeysKey(this.connection.prefix, roomId, inc)
    await BackendCall.run(async (call) => {
      let cursor = '0'
      let dropping: Promise<boolean> | undefined
      do {
        // A page's scan needs the last one's cursor, not its drop, which the manifest doesn't see.
        const [[next, keys], dropped] = await Promise.all([
          this.connection.send(RAW_COMMANDS.sscan, manifest, cursor, 'COUNT', String(LANE_PAGE_SIZE)),
          dropping,
        ])
        if (dropped === false) return
        cursor = next
        if (keys.length > 0) {
          dropping = call.write(() => this.connection.run(REDIS_COMMANDS.dropPage, { roomId, inc, keys }))
        } else {
          dropping = undefined
        }
      } while (cursor !== '0')
      if ((await dropping) === false) return
      await call.write(() => this.connection.run(REDIS_COMMANDS.dropIncarnation, { roomId, inc }))
    })
  }

  directoryPut(roomId: string, incTag: string, checkAt: number, minDelayMs: number): Promise<void> {
    // As the directory's tags hash holds it: its tag, then the version this put mints, which
    // no put of any room minted before, so the listing itself is what a delete compares.
    const listing = `${incTag} ${crypto.randomUUID()}`
    return this.connection.run(REDIS_COMMANDS.directoryPut, {
      roomId,
      listing,
      checkAt,
      minDelayMs,
    })
  }

  directoryDelete(roomId: string, version: string): Promise<void> {
    return this.connection.run(REDIS_COMMANDS.directoryDelete, { roomId, listing: version })
  }

  async directoryGet(roomId: string): Promise<Omit<DirectoryEntry, 'roomId'> | undefined> {
    const tagsKey = directoryTagsKey(this.connection.prefix)
    const listing = await this.connection.send(RAW_COMMANDS.hget, tagsKey, roomId)
    if (listing === null) return undefined
    return directoryEntry(roomId, listing)
  }

  async directoryList(prefix: string, cursor?: string): Promise<DirectoryPage> {
    const index = directoryIndexKey(this.connection.prefix)
    let min: string
    if (cursor === undefined) min = `[${prefix}`
    else min = `(${cursor}`
    const page = await this.connection.send(
      RAW_COMMANDS.zrangebylex,
      index,
      min,
      '+',
      'LIMIT',
      '0',
      String(this.kit.DIRECTORY_PAGE_SIZE + 1),
    )
    const matching: string[] = []
    for (const member of page) {
      if (member.startsWith(prefix)) matching.push(member)
      else break
    }
    const roomIds = matching.slice(0, this.kit.DIRECTORY_PAGE_SIZE)
    const last = roomIds.at(-1)
    if (last === undefined) return { entries: [] }
    const tagsKey = directoryTagsKey(this.connection.prefix)
    const tags = await this.connection.send(RAW_COMMANDS.hmget, tagsKey, ...roomIds)
    const entries = roomIds.flatMap((roomId, i) => {
      const listing = tags[i]
      if (listing === null || listing === undefined) return []
      return [directoryEntry(roomId, listing)]
    })
    if (matching.length > this.kit.DIRECTORY_PAGE_SIZE) return { entries, cursor: last }
    return { entries }
  }

  async directoryDue(): Promise<DirectoryEntry[]> {
    const due = await this.connection.run(REDIS_COMMANDS.directoryDue, { limit: this.kit.DIRECTORY_PAGE_SIZE })
    return due.map(({ roomId, listing }) => directoryEntry(roomId, listing))
  }

  private async memberLaneStarts(
    roomId: string,
    inc: string,
    member: string,
    on?: RedisClient,
  ): Promise<Starts | 'ended' | null> {
    const starts = new Map<string, LaneRecord>()
    let authority: string | null = null
    let cursor = '0'
    do {
      const page = await this.connection.run(REDIS_COMMANDS.memberLaneStarts, { roomId, inc, member, cursor }, on)
      if (page === null || page === 'ended') return page
      authority = this.sameAuthority(authority, page)
      cursor = page.read.cursor
      // Its member's order hash also holds its inbox lane, which an
      // every-track channel doesn't carry.
      for (const [laneKey, start] of page.read.starts) {
        if (this.kit.decodeLaneKey(laneKey).kind === 'binary') starts.set(laneKey, start)
      }
    } while (cursor !== '0')
    return { authority, starts }
  }

  private async trackLaneStarts(
    roomId: string,
    inc: string,
    track: string,
    on?: RedisClient,
  ): Promise<Starts | 'ended' | null> {
    const starts = new Map<string, LaneRecord>()
    let authority: string | null = null
    let cursor = '0'
    do {
      const page = await this.connection.run(REDIS_COMMANDS.trackLanes, { roomId, inc, track, cursor }, on)
      if (page === null || page === 'ended') return page
      authority = this.sameAuthority(authority, page)
      cursor = page.read.cursor
      if (page.read.lanes.length === 0) continue
      const marks = await this.connection.run(
        REDIS_COMMANDS.laneMarks,
        { roomId, inc, lanes: page.read.lanes, kit: this.kit },
        on,
      )
      if (marks === null || marks === 'ended') return marks
      authority = this.sameAuthority(authority, marks)
      for (const [i, laneKey] of page.read.lanes.entries()) {
        const mark = marks.read[i]
        if (mark !== undefined && mark !== null) starts.set(laneKey, mark)
      }
    } while (cursor !== '0')
    return { authority, starts }
  }
}

/** Whether the lane carries an app's messages. What Room says on the others is read or asked for again whole. */
function isMessageLane({ kind }: RoomSubscriptionSource['lane']): boolean {
  return kind !== 'control' && kind !== 'demand' && kind !== 'presence'
}

/** A binary commit also reaches its member's every-track and its track's every-member
 *  channels. */
function commitSendPlace({ lane, everyTrack, everyMember }: CommitChannels): SendPlace {
  if (everyTrack === null || everyMember === null) return { queue: lane, channels: [lane], failsOn: [lane] }
  const channels = [lane, everyTrack, everyMember]
  return { queue: lane, channels, failsOn: channels }
}

async function afterLaneTurn<T>(previous: Promise<BackendError | null>, commit: () => Promise<T>): Promise<T> {
  const away = await previous
  if (away !== null) throw notRun(away)
  return commit()
}

/** An accepted commit, with the delivery its frame's fence token proves. */
function fencedCommit(accepted: CommitAccepted, fence: DeliveryFence | null): CommitAccepted {
  if (fence === null) return accepted
  return { ...accepted, delivery: fence.delivery }
}

/** The entry of `roomId`'s `listing`: the tag before its version. */
function directoryEntry(roomId: string, listing: string): DirectoryEntry {
  const [incTag = listing] = listing.split(' ', 1)
  return { roomId, incTag, version: listing }
}
