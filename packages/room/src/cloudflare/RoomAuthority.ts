export { RoomAuthority }
export type { AcceptedCommitWire, CommitWire, InboxTake, OperationWire }

// A room's authority owns its time, state and fanout.

import type {
  CellCount,
  CellCounter,
  CellsExchange,
  CellsExchangeResult,
  HeadExchangeResult,
  HeadExpectation,
  HeadNext,
  LaneId,
  RoomHead,
  StaleCommit,
  CellSelector,
  CellsBeside,
  CellsRead,
  CheckIn,
  CheckedIn,
  CommitOptions,
  CommitTarget,
  RetainedFrame,
  RetainedOf,
  ExpiringCellsRead,
  DirectoryEntry,
  RequiredCells,
} from '../backend/contract.js'
import { cellSelection, retainedSelection } from '../backend/contract.js'
import {
  CLOUDFLARE_RETRY_WINDOW_MS,
  type BroadcastDelivery,
  type MessageId,
  type Place,
  getOrCreate,
  type CloudflareExtensionKit,
  type CloudflareRegions,
  type DurableStorage,
  type SqlStore,
  type MemberPlacement,
  type ServerEnd,
  type OrderingInfo,
  SequenceBlocks,
  Tick,
} from 'telefunc/__internal'
import { assert } from '../utils/assert.js'
import { OPERATION_COMMIT_LANE, type OperationWrites } from '../backend/operation.js'
import {
  ROOM_OPERATIONS,
  recordRequest,
  type OperationName,
  type OperationValue,
  type RoomOperationRequest,
} from '../server/store/roomOperations.js'
import { SEMANTIC_LANE, decodeRoomRecord, encodeRoomRecord, isMessageLane, lostReason } from '../server/lanes/lanes.js'
import { ROOM_CLOUDFLARE_PREFIX, ROOM_TOMBSTONE_TTL_MS } from '../server/common/constants.js'
import { fieldsOf, numberOf, textOf } from '../shared/readers.js'
import { reportLaneLost } from '../server/common/config.js'
import {
  PRESENCE_LANE_KEY,
  binaryLaneKeyPrefix,
  encodeLaneKey,
  everyMemberLaneKey,
  everyTrackLaneKey,
} from '../backend/laneKey.js'
import { commitPreconditionHolds, isOpenIncarnation, publicHead, unheldRequiredCell } from '../backend/semantics.js'
import {
  ROOM_JOIN_DEADLINE_MS,
  decodeOperationCall,
  regionDirectoryStub,
  regionDirectoryTarget,
  type OperationCall,
} from './objects.js'
import { deleteRetained, installRetained, listRetained, readRetained, retainedOwner } from './retained.js'
import { encodeRelays, incarnationOf, isLossyCommit, laneRoute, routeScope } from './routes.js'
import { RoomServers } from './RoomServers.js'
import {
  compareExchangeCells,
  cellLapsed,
  heldCell,
  compareExchangeHead,
  dropCellPrefix,
  dropIncarnationRows,
  initSchema,
  deleteLapsedHead,
  listOrphanIncarnations,
  nextMaintenanceDeadline,
  readCells,
  storedCells,
  keepCell,
  readCellPage,
  readLiveHead,
  readListedEntry,
  readUnsentListing,
  listWithHead,
  relistOver,
  resendListing,
  sequenceKey,
  sequencePrefix,
  type Transaction,
  type CellPage,
  type ListingPlace,
  readExpiringCells,
  writeExpiringCell,
  deleteExpiredCells,
  storeHandoff,
  listHandoffs,
  deleteHandoff,
  type Handoff,
  storeAnswer,
  readStoredAnswer,
  recordAnswerLoss,
  deleteExpiredAnswers,
} from './storage.js'
import { closesUnheldAt } from './unheld.js'

/** An inbox or control commit replies once its delivery was handed off,
 *  with why it was lost, if it was. */
type AcceptedCommitWire = {
  kind: 'accepted'
  seq: number
  timestamp: number
  lost?: string
}
/** A commit the transaction accepted: its order, the lanes it reaches, and the
 *  session DOs subscribed to them then. */
type AcceptedCommit = {
  kind: 'accepted'
  mark: OrderingInfo
  laneKeys: string[]
  routes: MemberPlacement[]
}
type CommitWire = AcceptedCommitWire | StaleCommit
/** An operation that ran, with its commit's receipt, or its incarnation stale. */
type OperationWire<Value> =
  | {
      kind: 'done'
      value: Value
      counters: Map<string, CellCounter>
      commit?: AcceptedCommitWire
      /** Set where its server takes the member's inbox from here on. */
      tookInbox?: true
    }
  | { kind: 'stale-incarnation' }
/** A member's inbox, which its server takes on its connection as the member joins. */
type InboxTake = { connection: string; scope: string }
/** What a join answered, kept by the inbox its server took with it, for a copy of the
 *  join that comes again. */
type StoredAnswer<Value> = {
  value: Value
  counters: Map<string, CellCounter>
  commit?: { seq: number; timestamp: number }
}
/** The inbox an operation takes, and how its stored answer's value reads back: a join's,
 *  the one operation that takes one. */
type CarriedInbox<Value> = { take: InboxTake; valueOf(stored: unknown): Value }

/** A join's value as `encodeRoomRecord()` stored it. */
function joinValueOf(value: unknown): OperationValue['join'] {
  if (value === 'lease-lost' || value === 'identity-taken') return value
  const { holds } = fieldsOf(value, "A stored join's value")
  return { holds: numberOf(holds, "A stored join's holds") }
}

/** A `StoredAnswer` as `encodeRoomRecord()` wrote it, its counters rebuilt key
 *  by key and its value by `valueOf`. */
function storedAnswerOf<Value>(bytes: Uint8Array, valueOf: (stored: unknown) => Value): StoredAnswer<Value> {
  const fields = fieldsOf(decodeRoomRecord(bytes), 'A stored answer')
  const stored = fields.counters
  assert(stored instanceof Map, "A stored answer's counters are not a map")
  const counters = new Map<string, CellCounter>()
  for (const [key, counter] of stored) {
    const { value, changedAt } = fieldsOf(counter, 'A stored counter')
    counters.set(textOf(key, "A stored counter's key"), {
      value: numberOf(value, "A stored counter's value"),
      changedAt: numberOf(changedAt, "A stored counter's change time"),
    })
  }
  const answer: StoredAnswer<Value> = { value: valueOf(fields.value), counters }
  if (fields.commit !== undefined) {
    const { seq, timestamp } = fieldsOf(fields.commit, "A stored answer's commit")
    answer.commit = {
      seq: numberOf(seq, "A stored answer's commit seq"),
      timestamp: numberOf(timestamp, "A stored answer's commit time"),
    }
  }
  return answer
}

const ROOM_MAINTENANCE_RETRY_MS = 30_000
/** When the alarm hands on a stored commit whose hand-on this run of the object hasn't settled. */
const ROOM_HANDOFF_RESUME_MS = 10_000
const CONTROL_LANE_KEY = encodeLaneKey(OPERATION_COMMIT_LANE)

type CommitSnapshot = {
  head: NonNullable<ReturnType<typeof readLiveHead>>
  until: number
  cells: Map<string, ReturnType<typeof heldCell>>
}

/** Room's part of a Durable Object that is a room's authority, fanning out through
 *  Broadcast's `regions`. Its tables are created on first use. */
class RoomAuthority {
  private readonly ctx: { storage: DurableStorage; waitUntil(promise: Promise<unknown>): void }
  private readonly regions: CloudflareRegions
  /** Its calls to its listing's region directory, which reach it in the order the listing
   *  changed. */
  private readonly links: CloudflareExtensionKit['links']
  /** The listing's versions this run is sending, one call at a time, until none is unsent. */
  private showing: Promise<void> | null = null
  private directoryUnavailable = false
  /** The alarm as this run set it, or undefined until it sets one: the first schedule of
   *  a run sets it, whatever an earlier run had set. */
  private alarmAt: number | null | undefined = undefined
  /** The stored commits this run of the object is handing on, each to why
   *  its hand-on lost it, or null. */
  private readonly handingOn = new Map<string, Promise<string | null>>()
  /** Whether this run handed on what an earlier one stored and didn't. */
  private resumed = false
  private snapshot: CommitSnapshot | undefined
  /** The session DOs connected here, and the lanes each takes. */
  private readonly servers: CloudflareExtensionKit['servers']
  private readonly kept: CloudflareExtensionKit['kept']
  private readonly roomServers: RoomServers
  private readonly sequences: SequenceBlocks
  /** The presence each incarnation's sessions relayed since the last tick,
   *  which forwards it as one batch. */
  private relays = new Map<string, Uint8Array[]>()
  private readonly relayTick = new Tick(() => this.forwardRelays())
  /** The batches forwarded, which number them. */
  private relayBatches = 0

  constructor(ctx: RoomAuthority['ctx'], { servers, kept, isHere, regions, links }: CloudflareExtensionKit) {
    this.ctx = ctx
    initSchema(ctx.storage.sql)
    this.sequences = new SequenceBlocks(ctx.storage.sql)
    this.links = links
    this.regions = regions
    this.servers = servers
    this.kept = kept
    this.roomServers = new RoomServers({
      sql: ctx.storage.sql,
      servers,
      isHere,
      runTogether: (inc, requests) => this.runTogether(inc, requests),
      commitLane: (target, payload) => this.commitLane(target, payload),
    })
    const maintenance = this.maintenance()
    if (maintenance.askAt < Infinity) ctx.waitUntil(this.scheduleMaintenanceIfNeeded(maintenance))
  }

  /** Whether the scope is of a lane that is still committed to: a server can't take one of
   *  an incarnation that closed. */
  hasScope(scope: string): boolean {
    return isOpenIncarnation(readLiveHead(this.ctx.storage.sql, Date.now()), incarnationOf(scope))
  }

  async serverEnded(server: string, end: ServerEnd): Promise<void> {
    await this.roomServers.ended(server, end)
    await this.scheduleMaintenanceIfNeeded()
  }

  async readHead(): Promise<RoomHead | null> {
    const head = readLiveHead(this.ctx.storage.sql, Date.now())
    if (head === null) return null
    return publicHead(head, head.config)
  }

  /** Lists what the head it stores lists, at `place`, in the same transaction: no call
   *  but a head's change lists a room or unlists it. */
  async compareExchangeHead(
    expected: HeadExpectation,
    next: HeadNext,
    place: ListingPlace,
  ): Promise<HeadExchangeResult> {
    const now = Date.now()
    const outcome = await this.scheduledTransaction((tx) => {
      const exchanged = compareExchangeHead(tx, { expected, next, now })
      if (exchanged.kind === 'committed') listWithHead(tx.sql, exchanged.head, now, place)
      return exchanged
    })
    if (outcome.kind === 'committed') {
      return { kind: 'committed', head: publicHead(outcome.head, outcome.head.config) }
    }
    const { current } = outcome
    if (current === null) return { kind: 'conflict', current: null }
    return { kind: 'conflict', current: publicHead(current, current.config) }
  }

  async readCells(inc: string, sel: CellSelector): Promise<CellsRead> {
    return readCells(this.ctx.storage.sql, inc, cellSelection(sel), Date.now())
  }

  async checkIn(inc: string, { keep, keys, lapsing }: CheckIn): Promise<CheckedIn> {
    const now = Date.now()
    const { sql } = this.ctx.storage
    const head = readLiveHead(sql, now)
    if (!isOpenIncarnation(head, inc)) return { kind: 'stale-incarnation' }
    const kept = keep !== undefined && keepCell(sql, inc, keep, now)
    return {
      kind: 'checked-in',
      kept,
      head: publicHead(head, head.config),
      cells: storedCells(sql, inc, cellSelection({ keys }), now).cells,
      lapsed: storedCells(sql, inc, cellSelection({ prefix: lapsing }), now).lapsed,
      controlSeq: this.sequences.last(sequenceKey(inc, CONTROL_LANE_KEY))?.seq ?? 0,
      now,
    }
  }

  async readExpiringCells(inc: string, keys: readonly string[]): Promise<ExpiringCellsRead> {
    return readExpiringCells(this.ctx.storage.sql, inc, keys, Date.now())
  }

  async readCellPage(inc: string, prefix: string, cursor?: string, beside?: CellsBeside): Promise<CellPage> {
    return readCellPage(this.ctx.storage.sql, { inc, prefix, cursor, now: Date.now(), beside })
  }

  async compareExchangeCells(inc: string, exchange: CellsExchange): Promise<CellsExchangeResult> {
    const now = Date.now()
    return this.transaction((tx) => compareExchangeCells(tx, { inc, exchange, now }))
  }

  /** `id`: of a message that is sent again where no answer came. */
  async commitLane(
    target: CommitTarget,
    payload: Uint8Array,
    opts?: CommitOptions,
    id?: MessageId,
  ): Promise<CommitWire> {
    const outcome = this.accept({ target, payload, opts, now: Date.now() })
    if (outcome.kind !== 'accepted') return outcome
    const lossy = isLossyCommit(target.lane, opts)
    return await this.deliver({ target, payload, id, accepted: outcome, lossy })
  }

  private accept({ target, payload, opts, now }: CommitIn): AcceptedCommit | StaleCommit {
    const { inc, lane } = target
    const snapshot = this.commitSnapshot(now)
    const commit = { inc, laneKind: lane.kind, closingLease: opts?.closingLease, now }
    if (snapshot === null || !commitPreconditionHolds(snapshot.head, commit)) {
      return { kind: 'stale-incarnation' }
    }
    const unheld = opts?.required && this.unheldCell(snapshot, inc, opts.required)
    if (unheld !== undefined) return { kind: 'stale-cell', key: unheld }

    const key = encodeLaneKey(lane)
    let laneKeys: string[]
    if (lane.kind === 'binary') {
      laneKeys = [key, everyTrackLaneKey(lane.member), everyMemberLaneKey(lane.track)]
    } else {
      laneKeys = [key]
    }
    const scopes = laneKeys.map((laneKey) => routeScope(inc, laneKey))
    const routes = this.servers.takersOf(scopes)
    const orderKey = sequenceKey(inc, key)
    let blockSize: number | undefined
    if (lane.kind === 'control') blockSize = 1
    if (opts?.retain !== true) {
      const mark = this.sequences.next(orderKey, now, { blockSize })
      return { kind: 'accepted', mark, laneKeys, routes }
    }
    const { owner } = opts
    const retain = ({ sql, sequences, undo }: Transaction) => {
      const mark = sequences.next(orderKey, now, { undo, blockSize })
      installRetained(sql, { inc, lane, payload, mark, owner })
      return mark
    }
    const mark = this.transaction(retain, () => true)
    return { kind: 'accepted', mark, laneKeys, routes }
  }

  /** The live head as commits read it, read again once it or a required cell read with it
   *  could have changed; null where no head is live. */
  private commitSnapshot(now: number): CommitSnapshot | null {
    if (this.snapshot !== undefined && this.snapshot.until > now) return this.snapshot
    const head = readLiveHead(this.ctx.storage.sql, now)
    if (head === null) return null
    this.snapshot = { head, until: head.expiresAt ?? Infinity, cells: new Map() }
    return this.snapshot
  }

  private unheldCell(snapshot: CommitSnapshot, inc: string, required: RequiredCells): string | undefined {
    return unheldRequiredCell(required, (key) =>
      getOrCreate(snapshot.cells, key, () => heldCell(this.ctx.storage.sql, inc, key)),
    )
  }

  /** Hands `payload` on to the sessions subscribed to the presence of `inc`, in the next
   *  tick's batch: it writes nothing, so an eviction loses what waits. */
  async relayPresence(inc: string, payload: Uint8Array): Promise<void> {
    const head = this.commitSnapshot(Date.now())?.head ?? null
    if (!isOpenIncarnation(head, inc)) return
    getOrCreate(this.relays, inc, () => []).push(payload)
    this.relayTick.due()
  }

  /** One batch per incarnation still open, to the sessions
   *  subscribed to its presence now. */
  private forwardRelays(): void {
    const relays = this.relays
    this.relays = new Map()
    const now = Date.now()
    const head = this.commitSnapshot(now)?.head ?? null
    for (const [inc, payloads] of relays) {
      if (!isOpenIncarnation(head, inc)) continue
      const routes = this.servers.takersOf([routeScope(inc, PRESENCE_LANE_KEY)])
      this.relayBatches++
      const forward: Forward = {
        inc,
        laneKeys: [PRESENCE_LANE_KEY],
        routes,
        payload: encodeRelays(payloads),
        info: { seq: this.relayBatches, timestamp: now },
        owed: false,
        lossy: false,
      }
      // Presence is at most once: a session that missed a relay
      // shows the member's next one.
      void this.forward(forward).catch(() => {})
    }
  }

  /** Runs the operation `request` names in one transaction, which a plan that throws
   *  rolls back, then hands its commit on. */
  async runOperation<N extends OperationName>(
    inc: string,
    request: OperationCall<N>,
  ): Promise<OperationWire<OperationValue[N]>> {
    return this.operate(inc, decodeOperationCall(request), undefined)
  }

  /** Runs a join as `runOperation()` does, and in the same turn its server takes the
   *  member's inbox: null, and nothing changed, where the server's connection isn't open.
   *  The answer is kept by the inbox: a copy of the call that comes within the call's
   *  deadline is answered as the call was, its commit's loss included, and changes
   *  nothing. A join that writes nothing takes nothing. */
  async runJoinWithInbox(
    inc: string,
    join: OperationCall<'join'>,
    inbox: InboxTake,
  ): Promise<OperationWire<OperationValue['join']> | null> {
    if (!this.servers.hasConnection(inbox.connection)) return null
    return this.operate(inc, decodeOperationCall(join), { take: inbox, valueOf: joinValueOf })
  }

  private async operate<N extends OperationName>(
    inc: string,
    request: RoomOperationRequest<N>,
    inbox: CarriedInbox<OperationValue[N]> | undefined,
  ): Promise<OperationWire<OperationValue[N]>> {
    assert(Object.hasOwn(ROOM_OPERATIONS, request.name))
    const now = Date.now()
    const outcome = this.transaction(
      (tx) => this.operationIn(tx, { inc, request, inbox, now }),
      (result) => result.kind === 'done' && !result.wrote,
    )
    if (outcome.kind === 'stale-incarnation') return outcome
    const tookInbox = inbox !== undefined && (outcome.kind === 'repeated' || outcome.wrote)
    if (tookInbox) this.servers.take(inbox.take.connection, [inbox.take.scope])
    if (outcome.kind === 'repeated') return this.answerAgain(inc, outcome)
    const { value, counters, handoff } = outcome
    // In this turn, so it leaves before anything committed after it.
    let handing: Promise<string | null> | null = null
    if (handoff !== null) handing = this.handOn(handoff)
    // The alarm deletes the expiring cells and the stored answer, as no server may be on
    // the room by then, hands on a commit whose hand-on didn't settle, and closes a room
    // that nothing holds.
    if (outcome.expiring || handoff !== null || tookInbox || counters.size > 0) {
      await this.scheduleMaintenanceIfNeeded()
    }
    const done: OperationWire<OperationValue[N]> = { kind: 'done', value, counters }
    if (tookInbox) done.tookInbox = true
    if (handoff !== null && handing !== null) done.commit = await receiptOf(handoff, handing)
    return done
  }

  /** Runs operations of this object's own in one transaction, and hands their commits on. */
  private runTogether(inc: string, requests: readonly RoomOperationRequest[]): void {
    const now = Date.now()
    const handoffs = this.transaction((tx) => {
      const committed: Handoff[] = []
      for (const request of requests) {
        const outcome = this.operationIn(tx, { inc, request, inbox: undefined, now })
        if (outcome.kind === 'done' && outcome.handoff !== null) committed.push(outcome.handoff)
      }
      return committed
    })
    for (const handoff of handoffs) this.ctx.waitUntil(this.handOn(handoff))
  }

  /** An operation's transaction: a copy answered as kept, which it looks up before the
   *  current head; then a stale incarnation, or the plan applied, its commit stored for
   *  the caller to hand on. */
  private operationIn<N extends OperationName>(
    tx: Transaction,
    { inc, request, inbox, now }: OperationIn<N>,
  ): OperationOutcome<OperationValue[N]> {
    const { sql } = tx
    if (inbox !== undefined) {
      const kept = readStoredAnswer(sql, inbox.take.scope)
      if (kept !== null) {
        const answer = storedAnswerOf(kept.answer, inbox.valueOf)
        return { kind: 'repeated', answer, lost: kept.lost }
      }
    }
    if (!isOpenIncarnation(readLiveHead(sql, now), inc)) return { kind: 'stale-incarnation' }
    const { value, writes } = recordRequest(request, {
      now,
      cell: (key) => heldCell(sql, inc, key),
      lapsed: (key) => cellLapsed(sql, inc, key, now),
    })
    const applied = applyOperation(tx, { inc, value, writes, now })
    if (inbox !== undefined && applied.wrote) keepAnswer(sql, { scope: inbox.take.scope, inc, applied, now })
    return applied
  }

  /** A copy of an operation that took its member's inbox: answered as the operation
   *  was, its commit's loss included, once its hand-on settled. */
  private async answerAgain<Value>(inc: string, { answer, lost }: Repeated<Value>): Promise<OperationWire<Value>> {
    const { value, counters, commit } = answer
    if (commit === undefined) return { kind: 'done', value, counters, tookInbox: true }
    this.resumeHandoffs()
    const key = handoffKey({ inc, laneKey: CONTROL_LANE_KEY, seq: commit.seq })
    const handing = this.handingOn.get(key)
    // One this run isn't handing on was handed on before, as its answer says.
    const receipt = await receiptOf(commit, handing ?? Promise.resolve(lost))
    return { kind: 'done', value, counters, commit: receipt, tookInbox: true }
  }

  /** Hands every commit an earlier run of the object stored and didn't hand on, in commit
   *  order, before anything this run commits; once per run, and again on the alarm. */
  private resumeHandoffs(again = false): void {
    if (this.resumed && !again) return
    this.resumed = true
    for (const handoff of listHandoffs(this.ctx.storage.sql)) {
      this.ctx.waitUntil(this.handOn(handoff))
    }
  }

  /** Hands a stored commit on to the session DOs subscribed to its lane now, once per run
   *  of the object; its row goes once the hand-on settled, lost or not. */
  private handOn(handoff: Handoff): Promise<string | null> {
    this.resumeHandoffs()
    const key = handoffKey(handoff)
    const handing = this.handingOn.get(key)
    if (handing !== undefined) return handing
    const { inc, laneKey, seq, timestamp, payload } = handoff
    const routes = this.servers.takersOf([routeScope(inc, laneKey)])
    const info = { seq, timestamp }
    const laneKeys = [laneKey]
    const delivery = this.forward({ inc, laneKeys, routes, payload, info, owed: true, lossy: false })
    const handed = this.settleHandOn(handoff, delivery)
    this.handingOn.set(key, handed)
    return handed
  }

  /** Once `handoff`'s hand-on settled, its row goes, and the answer of the operation that
   *  committed it keeps why it was lost, if it was, in the same transaction. */
  private async settleHandOn(handoff: Handoff, delivery: Promise<void>): Promise<string | null> {
    const lost = await lostReason(delivery)
    try {
      this.transaction(({ sql }) => {
        deleteHandoff(sql, handoff)
        if (lost !== null) recordAnswerLoss(sql, handoff.inc, handoff.seq, lost)
      })
    } finally {
      this.handingOn.delete(handoffKey(handoff))
    }
    await this.scheduleMaintenanceIfNeeded()
    return lost
  }

  /** Fans a commit out, and keeps a message for the sessions that miss it, in the turn that
   *  accepted it. The receipt waits until each session has it, or lost its connection; that
   *  of a lossy frame or a demand page doesn't. */
  private async deliver({ target, payload, id, accepted, lossy }: Delivered): Promise<AcceptedCommitWire> {
    this.resumeHandoffs()
    const { roomId, inc, lane } = target
    const { mark, laneKeys, routes } = accepted
    const owed = lane.kind === 'inbox' || lane.kind === 'control'
    const keptAs = routeScope(inc, encodeLaneKey(lane))
    let place: Place | undefined
    let before: number[] | undefined
    if (isMessageLane(lane) && !lossy) {
      const scopes = laneKeys.map((laneKey) => routeScope(inc, laneKey))
      place = this.kept.keep(keptAs, { scopes, payload, info: mark, id })
      // A private message that doesn't arrive is told to its sender, and forgotten here.
      if (!owed) before = this.servers.follow(scopes, place.at)
    }
    const delivery = this.forward({ inc, laneKeys, routes, payload, info: mark, id, place, before, owed, lossy })
    const receipt: AcceptedCommitWire = { kind: 'accepted', seq: mark.seq, timestamp: mark.timestamp }
    if (!owed && place === undefined) {
      // Report failed handoffs here. Relays log subsequent session RPC losses after intake.
      this.ctx.waitUntil(reportIfLost(delivery, roomId, lane))
      return receipt
    }
    let lost: string | null
    if (lane.kind === 'inbox' && routes.length === 0) lost = `no session holds the inbox of '${lane.member}'`
    else lost = await lostReason(delivery)
    if (lost === null) return receipt
    receipt.lost = lost
    // Its sender is told that it was lost.
    if (place !== undefined) this.kept.forget(keptAs, place)
    return receipt
  }

  /** Hands a commit to each session DO in commit order, through one relay per
   *  bucket when needed. A relay settles a delivery that is neither owed nor kept at its
   *  intake, and logs subsequent session RPC losses. All others await the session DOs. A
   *  missing receiver counts as a loss for owed deliveries. */
  private forward({ inc, laneKeys, routes, payload, info, id, place, before, owed, lossy }: Forward): Promise<void> {
    const routed = laneKeys.map((laneKey) => laneRoute(inc, laneKey))
    const delivery: BroadcastDelivery = { routes: routed, payload, info, id, place, before }
    if (owed) delivery.owed = true
    if (lossy) delivery.lossy = true
    return this.regions.forward(ROOM_CLOUDFLARE_PREFIX + inc, delivery, routes)
  }

  async readLaneOrder(inc: string, lane: LaneId): Promise<OrderingInfo | null> {
    return this.sequences.last(sequenceKey(inc, encodeLaneKey(lane)))
  }

  async readRetained(inc: string, lane: LaneId): Promise<RetainedFrame | null> {
    return readRetained(this.ctx.storage.sql, inc, lane)
  }

  async listRetained(inc: string, of?: RetainedOf): Promise<LaneId[]> {
    if (of === undefined) return listRetained(this.ctx.storage.sql, inc)
    return listRetained(this.ctx.storage.sql, inc, retainedSelection(of))
  }

  async dropIncarnation(inc: string): Promise<void> {
    await this.scheduledTransaction((tx) => {
      if (readLiveHead(tx.sql, Date.now())?.currentInc === inc) return
      this.dropIncarnationState(tx, inc)
    })
  }

  /** Sends the listing to its region's directory, waiting for the directory's answer; a
   *  call that fails leaves it due for the alarm. With `readVersion`, the version a
   *  repair found the directory showing, it sends it also when the directory has it,
   *  unless the listing is still at that version. */
  async directoryShow(readVersion?: string): Promise<void> {
    const now = Date.now()
    await this.scheduledTransaction(({ sql }) => {
      listWithHead(sql, readLiveHead(sql, now), now)
      if (readVersion !== undefined) relistOver(sql, Number(readVersion), now)
    })
    // The listing is stored: what the directory shows of it follows, here or from the alarm.
    await this.showInDirectory()
  }

  async directoryGet(): Promise<Omit<DirectoryEntry, 'roomId'> | undefined> {
    return readListedEntry(this.ctx.storage.sql)
  }

  async alarm(): Promise<void> {
    // Cloudflare unsets the alarm that runs this.
    this.alarmAt = null
    try {
      this.resumeHandoffs(true)
      this.closeDue(Date.now())
      await this.roomServers.askMissing(Date.now())
      await Promise.allSettled(this.handingOn.values())
      this.runSweep(Date.now())
      await this.scheduleMaintenanceIfNeeded()
      await this.showInDirectory()
    } finally {
      await this.scheduleMaintenanceIfNeeded()
    }
  }

  /** Closes a room that nothing held for its timeout, or whose close lease ran out, as its
   *  closer would have (`finishClose()`): in one transaction its `closed` frame, stored
   *  until handed on, and its closed tombstone, which unlists the room. The frame is handed
   *  on to the routes of its incarnation, which the sweep then drops as orphaned. */
  private closeDue(now: number): void {
    const handoff = this.transaction((tx): Handoff | null => {
      const { sql } = tx
      const head = readLiveHead(sql, now)
      const closerStopped = head?.closeLease !== undefined && head.closeLease.until < now
      const closesAt = closesUnheldAt(sql, now, head)
      if (!closerStopped && closesAt > now) return null
      assert(head !== null && head.currentInc !== null) // an open or a closing head names its incarnation
      const inc = head.currentInc
      const payload = encodeRoomRecord({ __r: 'closed' })
      const handoff = storeControlHandoff(tx, { inc, payload, now })
      const closed = compareExchangeHead(tx, {
        expected: { form: 'rev', rev: head.rev },
        next: {
          head: { rev: crypto.randomUUID(), currentInc: null, state: 'closed', config: head.config },
          ttlMs: ROOM_TOMBSTONE_TTL_MS,
        },
        now,
      })
      assert(closed.kind === 'committed') // the head just read
      listWithHead(sql, closed.head, now)
      return handoff
    })
    if (handoff !== null) this.ctx.waitUntil(this.handOn(handoff))
  }

  /** Storage only: a server learns at its next check-in that its incarnation went. The
   *  listing of a lapsed head goes. */
  private runSweep(now: number): void {
    this.transaction((tx) => {
      const { sql } = tx
      const head = readLiveHead(sql, now)
      listWithHead(sql, head, now)
      deleteLapsedHead(sql, now)
      deleteExpiredCells(sql, now)
      deleteExpiredAnswers(sql, now)
      const orphans = listOrphanIncarnations(sql, head?.currentInc ?? null)
      for (const inc of orphans) this.dropIncarnationState(tx, inc)
    })
  }

  private dropIncarnationState({ sql, sequences, undo }: Transaction, inc: string): void {
    sequences.forget(sequencePrefix(inc), undo)
    dropIncarnationRows(sql, inc)
  }

  /** The listing's unsent version to its region's directory, and each newer one that
   *  comes meanwhile; one whose call fails is due again a retry from now. */
  private showInDirectory(): Promise<void> {
    this.showing ??= this.sendListing().finally(() => {
      this.showing = null
    })
    return this.showing
  }

  private async sendListing(): Promise<void> {
    const { sql } = this.ctx.storage
    for (let unsent = readUnsentListing(sql); unsent !== null; unsent = readUnsentListing(sql)) {
      const { roomId, incTag, bucket, version } = unsent
      try {
        await this.links.call(
          regionDirectoryTarget(bucket),
          (peer) => regionDirectoryStub(peer).show(roomId, incTag, version),
          { deadline: Date.now() + CLOUDFLARE_RETRY_WINDOW_MS },
        )
      } catch (error) {
        if (!this.directoryUnavailable)
          console.error(new Error(`Could not sync Room directory for '${roomId}'`, { cause: error }))
        this.directoryUnavailable = true
        await this.scheduledTransaction(({ sql }) =>
          resendListing(sql, version, Date.now() + ROOM_MAINTENANCE_RETRY_MS),
        )
        return
      }
      this.directoryUnavailable = false
      await this.scheduledTransaction(({ sql }) => resendListing(sql, version, null))
    }
  }

  /** Runs `fn` in one SQLite transaction; a throw also undoes its in-memory sequence
   *  changes. The commit snapshot stays only where `keepsReads` says the result changed
   *  nothing it read. */
  private transaction<T>(fn: (tx: Transaction) => T, keepsReads?: (result: T) => boolean): T {
    const tx: Transaction = { sql: this.ctx.storage.sql, sequences: this.sequences, undo: [] }
    try {
      const result = this.ctx.storage.transactionSync(() => fn(tx))
      if (keepsReads?.(result) !== true) this.snapshot = undefined
      return result
    } catch (error) {
      this.snapshot = undefined
      for (const undo of tx.undo.reverse()) undo()
      throw error
    }
  }

  /** Runs `fn` in a transaction, then sets the alarm to what it stored. */
  private async scheduledTransaction<T>(fn: (tx: Transaction) => T): Promise<T> {
    const result = this.transaction(fn)
    await this.scheduleMaintenanceIfNeeded()
    return result
  }

  private maintenance() {
    const now = Date.now()
    const head = readLiveHead(this.ctx.storage.sql, now)
    return { now, head, askAt: this.roomServers.nextAsk(now, head) }
  }

  /** Sets the alarm to the next deadline in the turn of the write that stored it, with no
   *  `await` between them, so both are stored or neither. */
  private scheduleMaintenanceIfNeeded({ now, head, askAt } = this.maintenance()): Promise<void> {
    const { sql } = this.ctx.storage
    const dueAt = Math.min(closesUnheldAt(sql, now, head), askAt)
    const sweepAt = nextMaintenanceDeadline(sql, now, head?.currentInc ?? null) ?? Infinity
    const current = this.alarmAt
    let nextAlarm = Math.min(sweepAt, dueAt)
    if (nextAlarm === Infinity) {
      if (current === null) return Promise.resolve()
      this.alarmAt = null
      return this.ctx.storage.deleteAlarm()
    }
    if (sweepAt <= now) nextAlarm = Math.min(now + ROOM_MAINTENANCE_RETRY_MS, dueAt)
    if (current === nextAlarm) return Promise.resolve()
    // Never postpone an already-scheduled retry for work that is due now.
    if (sweepAt <= now && current !== undefined && current !== null && current <= nextAlarm) {
      return Promise.resolve()
    }
    this.alarmAt = nextAlarm
    return this.ctx.storage.setAlarm(nextAlarm)
  }
}

/** An operation's outcome in its transaction. */
type OperationOutcome<Value> = OperationApplied<Value> | { kind: 'stale-incarnation' } | Repeated<Value>
/** A copy of an operation, answered as the operation was. */
type Repeated<Value> = { kind: 'repeated'; answer: StoredAnswer<Value>; lost: string | null }
/** An operation, with the inbox it takes and keeps its answer by, if it takes one. */
type OperationIn<N extends OperationName> = {
  inc: string
  request: RoomOperationRequest<N>
  inbox: CarriedInbox<OperationValue[N]> | undefined
  now: number
}
/** A commit on `target`'s lane at `now`. */
type CommitIn = {
  target: CommitTarget
  payload: Uint8Array
  opts: CommitOptions | undefined
  now: number
}
/** A control commit stored until handed on. */
type StoredCommit = { inc: string; payload: Uint8Array; now: number }
type PlannedWrites<Value> = { inc: string; value: Value; writes: OperationWrites; now: number }
/** An applied operation's answer, kept by the scope of the inbox it took. */
type KeptOperation<Value> = {
  scope: string
  inc: string
  applied: OperationApplied<Value>
  now: number
}
/** An accepted commit to fan out; `lossy` where a newer one of its lane may replace it. */
type Delivered = {
  target: CommitTarget
  payload: Uint8Array
  id?: MessageId
  accepted: AcceptedCommit
  lossy: boolean
}
/** A frame committed on `laneKeys`, for the session DO of every route; `owed` where a
 *  receiver must take it, `lossy` where a newer one of its lane may replace it. */
type Forward = {
  inc: string
  laneKeys: readonly string[]
  routes: MemberPlacement[]
  payload: Uint8Array
  info: OrderingInfo
  id?: MessageId
  place?: Place
  before?: number[]
  owed: boolean
  lossy: boolean
}
type OperationApplied<Value> = {
  kind: 'done'
  value: Value
  counters: Map<string, CellCounter>
  /** Its commit, stored until handed on, or null where it committed nothing. */
  handoff: Handoff | null
  expiring: boolean
  wrote: boolean
}

/** Keeps an operation's answer for a copy of it that comes again. */
function keepAnswer<Value>(sql: SqlStore, { scope, inc, applied, now }: KeptOperation<Value>): void {
  const { value, counters, handoff } = applied
  const answer: StoredAnswer<Value> = { value, counters }
  if (handoff !== null) answer.commit = { seq: handoff.seq, timestamp: handoff.timestamp }
  const commitSeq = handoff?.seq ?? null
  storeAnswer(sql, {
    scope,
    inc,
    answer: encodeRoomRecord(answer),
    commitSeq,
    // A copy that comes past the join's deadline has no caller waiting for it.
    keptUntil: now + ROOM_JOIN_DEADLINE_MS,
  })
}

function writesNothing({ prefixes, members, mutations, counts, expiring, commit }: OperationWrites): boolean {
  return [prefixes, members, mutations, counts, expiring].every((writes) => writes.length === 0) && commit === null
}

/** Applies a plan's writes in a transaction that found `inc` open; its
 *  commit is stored until handed on. */
function applyOperation<Value>(
  tx: Transaction,
  { inc, value, writes, now }: PlannedWrites<Value>,
): OperationApplied<Value> {
  const { sql, sequences, undo } = tx
  for (const prefix of writes.prefixes) dropCellPrefix(sql, inc, prefix)
  let counts: CellCount[] | undefined
  if (writes.counts.length > 0) counts = writes.counts
  const exchange = { expect: [], mutations: writes.mutations, counts }
  const exchanged = compareExchangeCells(tx, { inc, exchange, now })
  assert(exchanged.kind === 'committed')
  for (const member of writes.members) {
    sequences.forget(sequenceKey(inc, encodeLaneKey({ kind: 'inbox', member })), undo)
    sequences.forget(sequencePrefix(inc) + binaryLaneKeyPrefix(member), undo)
    for (const lane of listRetained(sql, inc, { kind: 'binary-all', member })) {
      deleteRetained(sql, inc, lane)
    }
    if (retainedOwner(sql, inc, SEMANTIC_LANE) === member) deleteRetained(sql, inc, SEMANTIC_LANE)
  }
  for (const cell of writes.expiring) writeExpiringCell(sql, { inc, cell, now })
  let handoff: Handoff | null = null
  if (writes.commit !== null) {
    handoff = storeControlHandoff(tx, { inc, payload: writes.commit, now })
  }
  return {
    kind: 'done',
    value,
    counters: exchanged.counters,
    handoff,
    expiring: writes.expiring.length > 0,
    wrote: !writesNothing(writes),
  }
}

/** Orders a commit on the control lane and stores it until handed on. */
function storeControlHandoff({ sql, sequences, undo }: Transaction, { inc, payload, now }: StoredCommit): Handoff {
  const mark = sequences.next(sequenceKey(inc, CONTROL_LANE_KEY), now, { undo, blockSize: 1 })
  const handoff = { inc, laneKey: CONTROL_LANE_KEY, ...mark, payload }
  storeHandoff(sql, handoff, now + ROOM_HANDOFF_RESUME_MS)
  return handoff
}

/** A stored commit's receipt, once its hand-on settled. */
async function receiptOf(
  { seq, timestamp }: { seq: number; timestamp: number },
  handing: Promise<string | null>,
): Promise<AcceptedCommitWire> {
  const receipt: AcceptedCommitWire = { kind: 'accepted', seq, timestamp }
  const lost = await handing
  if (lost !== null) receipt.lost = lost
  return receipt
}

function handoffKey({ inc, laneKey, seq }: Pick<Handoff, 'inc' | 'laneKey' | 'seq'>): string {
  return JSON.stringify([inc, laneKey, seq])
}

/** Report a failed handoff of a demand page or lossy frame. */
async function reportIfLost(delivery: Promise<void>, roomId: string, lane: LaneId): Promise<void> {
  try {
    await delivery
  } catch (error) {
    reportLaneLost(roomId, lane, String(error))
  }
}
