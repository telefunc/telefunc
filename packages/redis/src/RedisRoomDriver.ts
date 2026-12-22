export { RedisRoomDriver }

import type { BackendReceiver, DriverAttempt } from 'telefunc/__internal'
import { BackendCall } from 'telefunc/__internal'
import type {
  CellCounter,
  CellsExchange,
  CellsExchangeResult,
  CommitAccepted,
  CommitResult,
  HeadExchangeResult,
  HeadExpectation,
  HeadNext,
  CommitKept,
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
  RoomHead,
  RoomOperation,
  CellSelector,
  CellsBeside,
  CellsRead,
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
import { staleStart } from './redisFailure.js'
import {
  channelKey,
  directoryIndexKey,
  directoryTagsKey,
  incarnationInvalidationChannel,
  incarnationKeysKey,
  memberOrderKey,
  orderKey,
  retainedKey,
  retainedLanesKey,
  retainedOfKey,
  retainedOfTrackKey,
  commitRoute,
  type CommitChannels,
  type CommitRoute,
  type FenceTokens,
} from './keys.js'
import { LANE_PAGE_SIZE, REDIS_COMMANDS, assertCommittable, type CommitInput, type CommitReply } from './commands.js'
import { decodeLaneOrder, laneWhere, type LaneStart, type StartRead, type Starts } from './orderRecord.js'
import { assert } from './assert.js'
import type { RedisConnection } from './RedisConnection.js'
import { neverReachedSubscription, type DeliveryFence, type Ordering } from './RedisSubscriptions.js'
import { RAW_COMMANDS } from './rawCommands.js'
import type { WaitRule } from './NewSubscriptionWait.js'

const NO_FENCE_TOKENS: FenceTokens = { lane: '', everyTrack: '', everyMember: '' }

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

/** A commit on its lane, with its route computed once for its wait and its command. */
type LaneCommit = { target: CommitTarget; route: CommitRoute; opts: CommitOptions | undefined }

/** Room's driver on a Redis backend: its store and lanes on `connection`,
 *  keyed and paged by Room's `kit`. */
class RedisRoomDriver implements RoomDriver {
  private readonly connection: RedisConnection
  private readonly kit: RoomPlaneKit
  /** A Cluster's last commit per lane. */
  private readonly laneTurns = new Map<string, Promise<void>>()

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

  async readExpiringCells(roomId: string, inc: string, keys: readonly string[]): Promise<ExpiringCellsRead> {
    return await this.connection.run(REDIS_COMMANDS.readExpiringCells, { roomId, inc, keys })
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

  /** Plans and applies `operation` until it applies over the cells it
   *  read, or its incarnation is gone. */
  private async operate<Args, Value>(
    roomId: string,
    inc: string,
    operation: RoomOperation<string, Args, Value>,
    args: Args,
  ): Promise<OperationResult<Value>> {
    for (;;) {
      const planned = await this.planOperation(roomId, inc, operation, args)
      if (planned === null) return { kind: 'stale-incarnation' }
      const outcome = await this.applyOperation(roomId, inc, planned)
      if (outcome.kind === 'conflict') continue
      if (outcome.kind === 'stale-incarnation') return outcome
      const done: OperationResult<Value> = {
        kind: 'done',
        value: planned.value,
        counters: outcome.counters,
      }
      if (outcome.commit !== undefined) done.commit = outcome.commit
      return done
    }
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
    const operate = async (payload: Uint8Array) => {
      const fence = this.connection.subscriptions.prepareFence(channels)
      const commit: CommitInput = {
        roomId,
        inc,
        lane,
        laneKey,
        channels,
        payload,
        retain: false,
        owner: undefined,
        closingLease: undefined,
        required: undefined,
        fenceTokens: fence.tokens,
        kit: this.kit,
      }
      const run = () => this.connection.run(REDIS_COMMANDS.operation, { ...input, commit })
      try {
        if (!isCluster(this.connection.client)) return { fence, outcome: await run() }
        const outcome = await this.inLaneTurn(laneTurnKey(roomId, inc, laneKey), run)
        return { fence, outcome }
      } catch (error) {
        fence.cancel()
        throw error
      }
    }
    const { fence, outcome } = await this.inCommitTurn(channels, writes.commit, operate)
    if (outcome.kind !== 'done') {
      fence.cancel()
      return outcome
    }
    const commit = fencedCommit(outcome.commit, fence)
    if (commit === null) {
      assert(outcome.commit === null) // the script found the incarnation open
      return { kind: 'done', counters: outcome.counters }
    }
    return { kind: 'done', counters: outcome.counters, commit }
  }

  commitLane(target: CommitTarget, payload: Uint8Array, opts?: CommitOptions): Promise<CommitResult> {
    const { sends, prefix } = this.connection
    const commit: LaneCommit = { target, route: commitRoute(prefix, target, this.kit), opts }
    // A close commits under its lease, which would lapse before the wait ends.
    if (!sends.sendsMayWait || opts?.closingLease !== undefined) {
      return this.commitNow(commit, payload)
    }
    const waiting = sends.waitTurn(commitWaitRule(commit.route.channels), payload)
    if (waiting === null) return this.commitNow(commit, payload)
    return waiting.run((owned) => this.commitNow(commit, owned))
  }

  /** Sends now, or in its turn behind the sends that wait for a new subscription. */
  private inCommitTurn<T>(
    channels: CommitChannels,
    payload: Uint8Array,
    send: (owned: Uint8Array) => Promise<T>,
  ): Promise<T> {
    const { sends } = this.connection
    if (!sends.sendsMayWait) return send(payload)
    const waiting = sends.waitTurn(commitWaitRule(channels), payload)
    if (waiting === null) return send(payload)
    return waiting.run(send)
  }

  /** A delivered payload is published, and a stored one is also committed,
   *  so both meet the commit's rule: a stored one is kept in a value of its
   *  own, which Redis takes far larger. */
  assertCommittable(lane: LaneId, payload: Uint8Array, _kept: CommitKept): void {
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
    let ordering: Ordering
    if (kind === 'presence') ordering = { kind: 'relay' }
    else ordering = { kind: 'lane', readStarts: (on) => this.readStarts(source, on) }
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
      receiver,
      reportMissed: (count) =>
        this.kit.reportLaneLost(source.roomId, source.lane, neverReachedSubscription(count, 'commit')),
      holder,
    })
  }

  /** Each of the source's lanes' last commit, read once its SUBSCRIBE is
   *  acknowledged, by the lane key its frames carry on a fan-in channel and `''`
   *  on another; `'ended'` once the room's stored head says the source's
   *  incarnation ended (closed, lapsed or replaced), null once no stored head says
   *  so. `on`: a former master to read them from. */
  private async readStarts(source: RoomSubscriptionSource, on?: RedisClient): Promise<Starts | 'ended' | null> {
    const { roomId, inc, lane } = source
    if (lane.kind === 'binary-all') return await this.memberLaneStarts(roomId, inc, lane.member, on)
    if (lane.kind === 'binary-track') return await this.trackLaneStarts(roomId, inc, lane.track, on)
    const laneKey = this.kit.encodeLaneKey(lane)
    const read = await this.connection.run(REDIS_COMMANDS.laneStart, { ...source, laneKey }, on)
    if (read === null || read === 'ended') return read
    return { authority: read.authority, starts: read.read }
  }

  /** A fan-in start reads page by page: every page from the history of the
   *  first, or it is read again. */
  private sameAuthority(first: string | null, read: StartRead<unknown>): string {
    if (first !== null && read.authority !== first) {
      throw staleStart(addressOf(this.connection.client))
    }
    return read.authority
  }

  private commitNow(commit: LaneCommit, payload: Uint8Array): Promise<CommitResult> {
    const send = () => this.sendCommit(commit, payload)
    if (!isCluster(this.connection.client)) return send()
    // A Cluster re-sends a command Redis refused with TRYAGAIN (its slot migrating) or
    // CLUSTERDOWN (a failover) after a delay, so a later commit on the lane could land
    // first: each is sent once the one before it was answered.
    const { target, route } = commit
    return this.inLaneTurn(laneTurnKey(target.roomId, target.inc, route.laneKey), send)
  }

  private inLaneTurn<T>(turnKey: string, commit: () => Promise<T>): Promise<T> {
    const previous = this.laneTurns.get(turnKey)
    let committing: Promise<T>
    if (previous === undefined) committing = commit()
    else committing = previous.then(commit)
    const release = () => {
      if (this.laneTurns.get(turnKey) === turn) this.laneTurns.delete(turnKey)
    }
    const turn: Promise<void> = committing.then(release, release)
    this.laneTurns.set(turnKey, turn)
    return committing
  }

  private async sendCommit({ target, route, opts }: LaneCommit, payload: Uint8Array): Promise<CommitResult> {
    const { roomId, inc, lane } = target
    const { laneKey, channels } = route
    let fence: DeliveryFence | null = null
    if (lane.kind === 'inbox' || lane.kind === 'control') {
      fence = this.connection.subscriptions.prepareFence(channels)
    }
    let reply
    try {
      reply = await this.connection.run(REDIS_COMMANDS.commit, {
        roomId,
        inc,
        lane,
        laneKey,
        channels,
        payload,
        retain: opts?.retain === true,
        owner: opts?.owner,
        closingLease: opts?.closingLease,
        required: opts?.required,
        fenceTokens: fence?.tokens ?? NO_FENCE_TOKENS,
        kit: this.kit,
      })
    } catch (error) {
      fence?.cancel()
      throw error
    }
    return fencedCommit(reply, fence) ?? reply
  }

  async readLaneOrder(roomId: string, inc: string, lane: LaneId): Promise<{ seq: number } | null> {
    const laneKey = this.kit.encodeLaneKey(lane)
    const { prefix } = this.connection
    let record: Buffer | null
    if (lane.kind === 'inbox' || lane.kind === 'binary') {
      const memberKey = memberOrderKey(prefix, roomId, inc, lane.member)
      record = await this.connection.send(RAW_COMMANDS.hgetBytes, memberKey, laneKey)
    } else {
      record = await this.connection.send(RAW_COMMANDS.getBytes, orderKey(prefix, roomId, inc, laneKey))
    }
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
    const listing = directoryListing(incTag, crypto.randomUUID())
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
    const starts = new Map<string, LaneStart>()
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
    const starts = new Map<string, LaneStart>()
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
      authority = this.sameAuthority(authority, marks)
      for (const [i, laneKey] of page.read.lanes.entries()) {
        const mark = marks.read[i]
        if (mark !== undefined && mark !== null) starts.set(laneKey, mark)
      }
    } while (cursor !== '0')
    return { authority, starts }
  }
}

/** A binary commit also reaches its member's every-track and its track's every-member
 *  channels, and its waiting bytes count against its member's. */
function commitWaitRule({ lane, everyTrack, everyMember }: CommitChannels): WaitRule {
  if (everyTrack === null || everyMember === null) {
    return { queue: lane, channels: [lane], failsOn: [lane], budget: lane }
  }
  const channels = [lane, everyTrack, everyMember]
  return { queue: lane, channels, failsOn: channels, budget: everyTrack }
}

/** An accepted commit, with the delivery its frame's fence token proves; null for any
 *  other reply, which cancels the fence. */
function fencedCommit(reply: CommitReply | CommitResult | null, fence: DeliveryFence | null): CommitAccepted | null {
  if (reply?.kind !== 'accepted') {
    fence?.cancel()
    return null
  }
  const accepted: CommitAccepted = { kind: 'accepted', seq: reply.seq, timestamp: reply.timestamp }
  if (fence !== null) accepted.delivery = fence.delivery
  return accepted
}

/** The turn a Cluster's commits to one lane take. */
function laneTurnKey(roomId: string, inc: string, laneKey: string): string {
  return JSON.stringify([roomId, inc, laneKey])
}

/** A room's listing as the directory's tags hash holds it: its tag, then the
 *  version its put minted, which no put of any room minted before, so the listing
 *  itself is the version a delete compares. */
function directoryListing(incTag: string, version: string): string {
  return `${incTag} ${version}`
}

/** The entry of `roomId`'s `listing`: the tag before its version. */
function directoryEntry(roomId: string, listing: string): DirectoryEntry {
  const [incTag = listing] = listing.split(' ', 1)
  return { roomId, incTag, version: listing }
}
