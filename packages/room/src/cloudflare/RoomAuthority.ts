export { RoomAuthority }
export type { AcceptedCommitWire, CheckInWire, CommitWire, OperationWire, RegisterWire, RenewWire }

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
  KeptCell,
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
  LEASE_CALL_DEADLINE_MS,
  type BroadcastDelivery,
  getOrCreate,
  leaseRegistered,
  Leases,
  type CloudflareExtensionKit,
  type CloudflareRegions,
  type DurableStorage,
  type SqlStore,
  type LeaseOrder,
  type LeaseRegistered,
  type LeaseRemoved,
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
import { SEMANTIC_LANE, decodeRoomRecord, encodeRoomRecord, lostReason } from '../server/lanes/lanes.js'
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
import {
  encodeRelays,
  incarnationScopes,
  isLossyCommit,
  laneRoute,
  routeLease,
  routeScope,
  type RouteInstallation,
} from './routes.js'
import {
  compareExchangeCells,
  heldCell,
  compareExchangeHead,
  dropCellPrefix,
  dropIncarnationRows,
  initSchema,
  deleteLapsedHead,
  listOrphanIncarnations,
  hasIncarnation,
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
  type AnswerKey,
  type Handoff,
  storeAnswer,
  readStoredAnswer,
  recordAnswerLoss,
  deleteExpiredAnswers,
} from './storage.js'

/** An inbox or control commit replies once its delivery was handed off,
 *  with why it was lost, if it was. */
type AcceptedCommitWire = {
  kind: 'accepted'
  seq: number
  timestamp: number
  lost?: string
}
/** A session DO subscribed to a lane, and the bucket it is in. */
type RoutePlacement = ReturnType<Leases['live']>[number]
/** A commit the transaction accepted: its order, the lanes it reaches, and the
 *  session DOs subscribed to them then. */
type AcceptedCommit = {
  kind: 'accepted'
  mark: OrderingInfo
  laneKeys: string[]
  routes: RoutePlacement[]
}
type CommitWire = AcceptedCommitWire | StaleCommit
/** An operation that ran, with its commit's receipt, or its incarnation stale, or the
 *  inbox lease it carried overtaken by a later write of its session's on that inbox. */
type OperationWire<Value> =
  | {
      kind: 'done'
      value: Value
      counters: Map<string, CellCounter>
      commit?: AcceptedCommitWire
      /** Set where it registered the inbox lease it carried, now or when it came before. */
      registered?: true
    }
  | { kind: 'stale-incarnation' }
  | { kind: 'overtaken' }
/** A member's exact inbox lease, which a join registers in its own
 *  transaction, under the session's `order`. */
type InboxLease = { route: RouteInstallation; order: LeaseOrder }
/** What a join that registered its inbox lease answered, kept by the lease's order
 *  for a copy of it that comes again. */
type StoredAnswer<Value> = {
  value: Value
  counters: Map<string, CellCounter>
  commit?: { seq: number; timestamp: number }
}
/** The inbox lease an operation registers, and how its stored answer's value reads back:
 *  a join's, the one operation that carries an inbox. */
type CarriedInbox<Value> = { lease: InboxLease; valueOf(stored: unknown): Value }

/** A join's value as `encodeRoomRecord()` stored it. */
function joinValueOf(value: unknown): OperationValue['join'] {
  assert(
    value === 'joined' || value === 'lease-lost' || value === 'identity-taken',
    "A stored join's value is none that a join answers",
  )
  return value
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

/** A route registered, refused because its incarnation is dropped or closing, or not, as
 *  the lease registration says. */
type RegisterWire = LeaseRegistered | 'dropped'
/** A route renewed, lapsed on its own, or deleted with its dropped incarnation. */
type RenewWire = 'renewed' | 'lapsed' | 'dropped'

/** A check-in's answer, with that of each route it renewed. */
type CheckInWire = { checked: CheckedIn; renewals: RenewWire[] }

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
  private readonly leases: Leases
  private readonly sequences: SequenceBlocks
  /** The presence each incarnation's sessions relayed since the last tick,
   *  which forwards it as one batch. */
  private relays = new Map<string, Uint8Array[]>()
  private readonly relayTick = new Tick(() => this.forwardRelays())
  /** The batches forwarded, which number them. */
  private relayBatches = 0

  constructor(ctx: RoomAuthority['ctx'], { regions, links }: CloudflareExtensionKit) {
    this.ctx = ctx
    initSchema(ctx.storage.sql)
    this.sequences = new SequenceBlocks(ctx.storage.sql)
    this.leases = new Leases(ctx.storage.sql)
    this.links = links
    this.regions = regions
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

  /** A server's check-in, which also renews its routes here. */
  async checkIn(inc: string, request: CheckIn, routes: RouteInstallation[]): Promise<CheckInWire> {
    const renewals = await this.renewRoutes(routes)
    return { checked: this.checkedIn(inc, request, Date.now()), renewals }
  }

  private checkedIn(inc: string, { keep, keys, lapsing }: CheckIn, now: number): CheckedIn {
    const { sql } = this.ctx.storage
    const head = readLiveHead(sql, now)
    if (!isOpenIncarnation(head, inc)) return { kind: 'stale-incarnation' }
    const kept = keep !== undefined && this.keepCell(inc, keep, now)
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

  private keepCell(inc: string, cell: KeptCell, now: number): boolean {
    const outcome = keepCell(this.ctx.storage.sql, inc, cell, now)
    // Commits that read it lapsed read it again.
    if (outcome === 'revived') this.snapshot = undefined
    return outcome !== 'gone'
  }

  async readExpiringCells(inc: string, keys: readonly string[]): Promise<ExpiringCellsRead> {
    return readExpiringCells(this.ctx.storage.sql, inc, keys, Date.now())
  }

  async readCellPage(inc: string, prefix: string, cursor?: string, beside?: CellsBeside): Promise<CellPage> {
    return readCellPage(this.ctx.storage.sql, { inc, prefix, cursor, now: Date.now(), beside })
  }

  async compareExchangeCells(inc: string, exchange: CellsExchange): Promise<CellsExchangeResult> {
    const now = Date.now()
    const outcome = this.transaction(
      (tx) => compareExchangeCells(tx, { inc, exchange, now }),
      (result) => result.kind === 'extended',
    )
    if (outcome.kind === 'extended') return { kind: 'committed', counters: new Map() }
    return outcome
  }

  async commitLane(target: CommitTarget, payload: Uint8Array, opts?: CommitOptions): Promise<CommitWire> {
    const outcome = this.accept({ target, payload, opts, now: Date.now() })
    if (outcome.kind !== 'accepted') return outcome
    const lossy = isLossyCommit(target.lane, opts)
    return await this.deliver({ target, payload, accepted: outcome, lossy })
  }

  private accept({ target, payload, opts, now }: CommitIn): AcceptedCommit | StaleCommit {
    const { inc, lane } = target
    const snapshot = this.commitSnapshot(now)
    const commit = { inc, laneKind: lane.kind, closingLease: opts?.closingLease, now }
    if (snapshot === null || !commitPreconditionHolds(snapshot.head, commit)) {
      return { kind: 'stale-incarnation' }
    }
    const unheld = opts?.required && this.unheldCell(snapshot, inc, opts.required, now)
    if (unheld !== undefined) return { kind: 'stale-cell', key: unheld }

    const key = encodeLaneKey(lane)
    let laneKeys: string[]
    if (lane.kind === 'binary') {
      laneKeys = [key, everyTrackLaneKey(lane.member), everyMemberLaneKey(lane.track)]
    } else {
      laneKeys = [key]
    }
    const scopes = laneKeys.map((laneKey) => routeScope(inc, laneKey))
    const routes = this.leases.live(scopes, now)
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

  /** Cache found cells until the first live one can lapse. */
  private unheldCell(snapshot: CommitSnapshot, inc: string, required: RequiredCells, now: number): string | undefined {
    return unheldRequiredCell(required, (key) =>
      getOrCreate(snapshot.cells, key, () => {
        const cell = heldCell(this.ctx.storage.sql, inc, key, now)
        if (cell?.lapsesAt != null && !cell.lapsed) {
          snapshot.until = Math.min(snapshot.until, cell.lapsesAt + 1)
        }
        return cell
      }),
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
      const routes = this.leases.live([routeScope(inc, PRESENCE_LANE_KEY)], now)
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
    const wire = await this.operate(inc, decodeOperationCall(request), undefined)
    assert(wire !== 'regrant') // only an inbox lease's write is under a grant
    return wire
  }

  /** Runs a join as `runOperation()` does, and the same transaction registers the
   *  member's exact inbox lease, and keeps the answer by the lease's order: a copy of the
   *  call that comes within the call's deadline is answered as the call was, its commit's
   *  loss included, and changes nothing. A join that writes nothing registers nothing. */
  async runJoinWithInbox(
    inc: string,
    join: OperationCall<'join'>,
    inbox: InboxLease,
  ): Promise<OperationWire<OperationValue['join']> | 'regrant'> {
    return this.operate(inc, decodeOperationCall(join), { lease: inbox, valueOf: joinValueOf })
  }

  private async operate<N extends OperationName>(
    inc: string,
    request: RoomOperationRequest<N>,
    inbox: CarriedInbox<OperationValue[N]> | undefined,
  ): Promise<OperationWire<OperationValue[N]> | 'regrant'> {
    assert(Object.hasOwn(ROOM_OPERATIONS, request.name))
    const now = Date.now()
    // The inbox lease it registers, and the order the session sent it
    // under, by which its answer is kept.
    let carried: OperationIn<N>['carried'] = null
    if (inbox !== undefined) {
      carried = { inbox, lease: { ...routeLease(inbox.lease.route), order: inbox.lease.order } }
    }
    // The value of a plan that wrote nothing, whose transaction then rolls
    // back the inbox lease it registered.
    const unwritten: { plan: Unwritten<OperationValue[N]> | null } = { plan: null }
    let outcome: OperationOutcome<OperationValue[N]>
    try {
      outcome = this.transaction(
        (tx) => {
          const planned = this.operationIn(tx, { inc, request, carried, now })
          if (planned.kind !== 'unwritten') return planned
          unwritten.plan = planned
          throw new NothingWritten()
        },
        (result) => carried === null && result.kind === 'done' && !result.wrote,
      )
    } catch (error) {
      if (!(error instanceof NothingWritten) || unwritten.plan === null) throw error
      return { kind: 'done', value: unwritten.plan.value, counters: new Map() }
    }
    if (outcome.kind === 'regrant') return 'regrant'
    if (outcome.kind === 'repeated') return this.answerAgain(inc, outcome)
    if (outcome.kind !== 'done') return outcome
    const { value, counters, handoff } = outcome
    // In this turn, so it leaves before anything committed after it.
    let handing: Promise<string | null> | null = null
    if (handoff !== null) handing = this.handOn(handoff)
    // The alarm deletes the expiring cells and the stored answer, as no server may be on
    // the room by then, and hands on a commit whose hand-on didn't settle.
    if (outcome.expiring || handoff !== null || carried !== null) {
      await this.scheduleMaintenanceIfNeeded()
    }
    const done: OperationWire<OperationValue[N]> = { kind: 'done', value, counters }
    if (inbox !== undefined) done.registered = true
    if (handoff !== null && handing !== null) done.commit = await receiptOf(handoff, handing)
    return done
  }

  /** An operation's transaction: a copy answered as kept, which it looks up before the
   *  current head; then a stale incarnation, a refused inbox lease, a carried plan that
   *  writes nothing, or the plan applied, its commit stored for the caller to hand on. */
  private operationIn<N extends OperationName>(
    tx: Transaction,
    { inc, request, carried, now }: OperationIn<N>,
  ): OperationOutcome<OperationValue[N]> | Unwritten<OperationValue[N]> {
    const { sql } = tx
    if (carried !== null) {
      const kept = readStoredAnswer(sql, carried.lease)
      if (kept !== null) {
        const answer = storedAnswerOf(kept.answer, carried.inbox.valueOf)
        return { kind: 'repeated', answer, lost: kept.lost }
      }
    }
    if (!isOpenIncarnation(readLiveHead(sql, now), inc)) return { kind: 'stale-incarnation' }
    const lease = carried?.lease ?? null
    if (lease !== null) {
      const refusal = inboxRefusal(this.leases.register({ lease, order: lease.order, now }))
      if (refusal !== null) return refusal
    }
    const { value, writes } = recordRequest(request, {
      now,
      cell: (key) => heldCell(sql, inc, key, now)?.bytes,
      lapsed: (key) => heldCell(sql, inc, key, now)?.lapsed === true,
    })
    if (lease !== null && writesNothing(writes)) return { kind: 'unwritten', value }
    const applied = applyOperation(tx, { inc, value, writes, now })
    if (lease !== null) keepAnswer(sql, { lease, inc, applied, now })
    return applied
  }

  /** A copy of an operation that registered its inbox lease: answered as the operation
   *  was, its commit's loss included, once its hand-on settled. */
  private async answerAgain<Value>(inc: string, { answer, lost }: Repeated<Value>): Promise<OperationWire<Value>> {
    const { value, counters, commit } = answer
    if (commit === undefined) return { kind: 'done', value, counters, registered: true }
    this.resumeHandoffs()
    const key = handoffKey({ inc, laneKey: CONTROL_LANE_KEY, seq: commit.seq })
    const handing = this.handingOn.get(key)
    // One this run isn't handing on was handed on before, as its answer says.
    const receipt = await receiptOf(commit, handing ?? Promise.resolve(lost))
    return { kind: 'done', value, counters, commit: receipt, registered: true }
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
    const routes = this.leases.live([routeScope(inc, laneKey)], Date.now())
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

  /** Fans a commit out; an inbox or control commit's receipt waits for its handoff. */
  private async deliver({ target, payload, accepted, lossy }: Delivered): Promise<AcceptedCommitWire> {
    this.resumeHandoffs()
    const { roomId, inc, lane } = target
    const { mark, laneKeys, routes } = accepted
    const owed = lane.kind === 'inbox' || lane.kind === 'control'
    const delivery = this.forward({ inc, laneKeys, routes, payload, info: mark, owed, lossy })
    const receipt: AcceptedCommitWire = { kind: 'accepted', seq: mark.seq, timestamp: mark.timestamp }
    if (!owed) {
      // Report failed handoffs here. Relays log subsequent session RPC losses after intake.
      this.ctx.waitUntil(reportIfLost(delivery, roomId, lane))
      return receipt
    }
    if (lane.kind === 'inbox' && routes.length === 0) {
      receipt.lost = `no session holds the inbox of '${lane.member}'`
      return receipt
    }
    const lost = await lostReason(delivery)
    if (lost !== null) receipt.lost = lost
    return receipt
  }

  /** Hands a commit to each distinct session DO in commit order, through one relay per
   *  bucket when needed. Non-owed relay deliveries settle at relay intake, and the relay
   *  logs subsequent session RPC losses. Direct and owed deliveries await the session
   *  DOs. A missing receiver counts as a loss for owed deliveries. */
  private forward({ inc, laneKeys, routes, payload, info, owed, lossy }: Forward): Promise<void> {
    const members = new Map<string, RoutePlacement>()
    for (const route of routes) members.set(route.member, route)
    const routed = laneKeys.map((laneKey) => laneRoute(inc, laneKey))
    const delivery: BroadcastDelivery = { routes: routed, payload, info }
    if (owed) delivery.owed = true
    if (lossy) delivery.lossy = true
    return this.regions.forward(ROOM_CLOUDFLARE_PREFIX + inc, delivery, members.values())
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

  /** A grant for a session DO's writes of routes here (`leases.ts` of core). */
  async grantHolder(sessionDoId: string): Promise<number> {
    return this.scheduledTransaction(() => this.leases.grant(sessionDoId, Date.now()))
  }

  async registerRoute(route: RouteInstallation, order: LeaseOrder): Promise<RegisterWire> {
    const now = Date.now()
    const registration = this.transaction(({ sql }): RegisterWire => {
      if (!isOpenIncarnation(readLiveHead(sql, now), route.inc)) return 'dropped'
      return leaseRegistered(this.leases.register({ lease: routeLease(route), order, now }))
    })
    if (registration === 'registered') await this.scheduleMaintenanceIfNeeded()
    return registration
  }

  /** Renews each route, or says it lapsed or went with its dropped incarnation. The
   *  session registers lapsed routes again and closes routes whose incarnation ended. */
  async renewRoutes(routes: RouteInstallation[]): Promise<RenewWire[]> {
    const now = Date.now()
    return routes.map((route) => {
      if (this.leases.renew({ lease: routeLease(route), now }) === 'renewed') return 'renewed'
      if (hasIncarnation(this.ctx.storage.sql, route.inc)) return 'lapsed'
      return 'dropped'
    })
  }

  async unsubscribeRoute(route: RouteInstallation, order: LeaseOrder): Promise<LeaseRemoved> {
    const lease = routeLease(route)
    return this.scheduledTransaction(() => this.leases.remove({ lease, order, now: Date.now() }))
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
      this.finishStoppedClose(Date.now())
      await Promise.allSettled(this.handingOn.values())
      this.runSweep(Date.now())
      await this.scheduleMaintenanceIfNeeded()
      await this.showInDirectory()
    } finally {
      await this.scheduleMaintenanceIfNeeded()
    }
  }

  /** Finishes the close of a closing head whose close lease ran out, as its closer would
   *  have (`finishClose()`): in one transaction its `closed` frame, stored until handed
   *  on, and its closed tombstone, which unlists the room. The frame is handed on to the
   *  routes of its incarnation, which the sweep then drops as orphaned. */
  private finishStoppedClose(now: number): void {
    const handoff = this.transaction((tx): Handoff | null => {
      const { sql } = tx
      const head = readLiveHead(sql, now)
      if (head?.state !== 'closing' || head.closeLease === undefined || head.closeLease.until >= now) {
        return null
      }
      const inc = head.currentInc
      assert(inc !== null) // a closing head names its incarnation
      const payload = encodeRoomRecord({ __r: 'closed' })
      const handoff = storeControlHandoff(tx, { inc, payload, now })
      const closed = compareExchangeHead(tx, {
        expected: { form: 'finalize', rev: head.rev, lease: head.closeLease.id },
        next: {
          head: { rev: crypto.randomUUID(), currentInc: null, state: 'closed', config: head.config },
          ttlMs: ROOM_TOMBSTONE_TTL_MS,
        },
        now,
      })
      assert(closed.kind === 'committed') // the closing head just read, under its own lease
      listWithHead(sql, closed.head, now)
      return handoff
    })
    if (handoff !== null) void this.handOn(handoff)
  }

  /** Storage only: a session whose route lapsed or whose incarnation went learns it at
   *  its next renewal, and the listing of a lapsed head goes. */
  private runSweep(now: number): void {
    this.transaction((tx) => {
      const { sql } = tx
      const head = readLiveHead(sql, now)
      listWithHead(sql, head, now)
      deleteLapsedHead(sql, now)
      this.leases.sweep(now)
      deleteExpiredCells(sql, now)
      deleteExpiredAnswers(sql, now)
      const orphans = listOrphanIncarnations(sql, head?.currentInc ?? null)
      for (const inc of orphans) this.dropIncarnationState(tx, inc)
    })
  }

  private dropIncarnationState({ sql, sequences, undo }: Transaction, inc: string): void {
    sequences.forget(sequencePrefix(inc), undo)
    this.leases.drop(incarnationScopes(inc))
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
          { deadline: Date.now() + LEASE_CALL_DEADLINE_MS },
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

  /** Sets the alarm to the next deadline in the turn of the write that stored it, with no
   *  `await` between them, so both are stored or neither. */
  private scheduleMaintenanceIfNeeded(): Promise<void> {
    const now = Date.now()
    const deadline = Math.min(
      nextMaintenanceDeadline(this.ctx.storage.sql, now) ?? Infinity,
      this.leases.nextSweep(now) ?? Infinity,
    )
    const current = this.alarmAt
    if (deadline === Infinity) {
      if (current === null) return Promise.resolve()
      this.alarmAt = null
      return this.ctx.storage.deleteAlarm()
    }
    let nextAlarm = deadline
    if (deadline <= now) nextAlarm = now + ROOM_MAINTENANCE_RETRY_MS
    if (current === nextAlarm) return Promise.resolve()
    // Never postpone an already-scheduled retry for work that is due now.
    if (deadline <= now && current !== undefined && current !== null && current <= nextAlarm) {
      return Promise.resolve()
    }
    this.alarmAt = nextAlarm
    return this.ctx.storage.setAlarm(nextAlarm)
  }
}

/** An operation's outcome in its transaction. */
type OperationOutcome<Value> =
  | OperationApplied<Value>
  | { kind: 'stale-incarnation' }
  | { kind: 'overtaken' }
  | { kind: 'regrant' }
  | Repeated<Value>
/** A carried operation's plan that wrote nothing: its transaction rolls
 *  back the inbox lease it registered. */
type Unwritten<Value> = { kind: 'unwritten'; value: Value }
/** A copy of an operation, answered as the operation was. */
type Repeated<Value> = { kind: 'repeated'; answer: StoredAnswer<Value>; lost: string | null }
/** An operation, with the inbox lease it registers and keeps its answer by, if it carries one. */
type OperationIn<N extends OperationName> = {
  inc: string
  request: RoomOperationRequest<N>
  carried: {
    inbox: CarriedInbox<OperationValue[N]>
    lease: AnswerKey & { lease: string; bucket: string }
  } | null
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
/** An applied operation's answer, kept by its inbox `lease`. */
type KeptOperation<Value> = {
  lease: AnswerKey
  inc: string
  applied: OperationApplied<Value>
  now: number
}
/** An accepted commit to fan out; `lossy` where a newer one of its lane may replace it. */
type Delivered = {
  target: CommitTarget
  payload: Uint8Array
  accepted: AcceptedCommit
  lossy: boolean
}
/** A frame committed on `laneKeys`, for the session DO of every route; `owed` where a
 *  receiver must take it, `lossy` where a newer one of its lane may replace it. */
type Forward = {
  inc: string
  laneKeys: readonly string[]
  routes: RoutePlacement[]
  payload: Uint8Array
  info: OrderingInfo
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

/** Rolls back an inbox lease's registration where its plan wrote nothing. */
class NothingWritten extends Error {}

/** Why an operation's inbox lease registration refuses it, or null where it registered. */
function inboxRefusal(written: LeaseRegistered | 'repeated'): { kind: 'regrant' } | { kind: 'overtaken' } | null {
  if (written === 'registered') return null
  if (written === 'regrant') return { kind: 'regrant' }
  // A later write of the session's on the inbox came first, or this copy
  // came once its answer's time was over.
  return { kind: 'overtaken' }
}

/** Keeps an operation's answer by its inbox lease's order, for a copy of it that comes again. */
function keepAnswer<Value>(sql: SqlStore, { lease, inc, applied, now }: KeptOperation<Value>): void {
  const { value, counters, handoff } = applied
  const answer: StoredAnswer<Value> = { value, counters }
  if (handoff !== null) answer.commit = { seq: handoff.seq, timestamp: handoff.timestamp }
  const commitSeq = handoff?.seq ?? null
  storeAnswer(sql, {
    key: lease,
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
  assert(exchanged.kind === 'committed' || exchanged.kind === 'extended')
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
  let counters: Map<string, CellCounter>
  if (exchanged.kind === 'committed') counters = exchanged.counters
  else counters = new Map()
  return {
    kind: 'done',
    value,
    counters,
    handoff,
    expiring: writes.expiring.length > 0,
    wrote:
      exchanged.kind === 'committed' ||
      writes.prefixes.length > 0 ||
      writes.members.length > 0 ||
      writes.expiring.length > 0 ||
      handoff !== null,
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

/** A data or binary frame a subscribed session DO didn't take is reported
 *  as lost on its room's lane. */
async function reportIfLost(delivery: Promise<void>, roomId: string, lane: LaneId): Promise<void> {
  try {
    await delivery
  } catch (error) {
    reportLaneLost(roomId, lane, String(error))
  }
}
