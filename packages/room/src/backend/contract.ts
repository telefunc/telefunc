export { CELL_PAGE_SIZE, DIRECTORY_PAGE_SIZE, cellSelection, retainedSelection }
export type {
  CellMutation,
  CellExpectation,
  CellCount,
  CellCounter,
  CellsExchange,
  CellsExchangeResult,
  CellSelector,
  CellSelection,
  CellsBeside,
  CellsRead,
  CheckIn,
  CheckedIn,
  KeptCell,
  ExpiringCell,
  ExpiringCellsRead,
  CommitKept,
  CommitOptions,
  RequiredCells,
  CommitTarget,
  DirectoryEntry,
  DirectoryPage,
  EveryMemberLane,
  EveryTrackLane,
  RetainedFrame,
  RetainedOf,
  CommitAccepted,
  CommitResult,
  DroppedCommit,
  ReplacedCommit,
  StaleCommit,
  StaleIncarnation,
  HeadExpectation,
  HeadExchangeResult,
  HeadNext,
  LaneId,
  OperationOptions,
  JoinOperationOptions,
  OperationName,
  OperationArgs,
  OperationValue,
  OperationOf,
  OperationResult,
  OperationTx,
  PresenceLane,
  RoomDriver,
  ServerSigns,
  SteppedMessage,
  RoomOperation,
  RoomHead,
  RoomPlaneKey,
  RoomPlaneKit,
  RoomSubscriptionSource,
}

import type { OrderedSends } from './OrderedSends.js'
import type { PlannedOperations } from './PlannedOperations.js'
import type { SignRounds } from './SignRounds.js'
import type { reportLaneLost } from '../server/common/config.js'
import type { OrderingInfo, PlaneKey, SubscriptionDriver } from 'telefunc/__internal'
import type { OperationArgs, OperationName, OperationOf, OperationValue } from '../server/store/roomOperations.js'
import type { isMessageLane, publishedBytes } from '../server/lanes/lanes.js'
import { hasKey } from '../shared/hasKey.js'

/** The cells a prefix read's page holds. */
const CELL_PAGE_SIZE = 1024
/** The entries a due read's page holds, and a directory list's per region: a
 *  Cloudflare page merges each region's. */
const DIRECTORY_PAGE_SIZE = 100

/** The key a backend serves Room's plane by:
 *  `servePlane(planeKey<RoomPlaneKey>('telefunc.room.plane'), (kit) => …)`. */
type RoomPlaneKey = PlaneKey<'telefunc.room.plane', RoomPlaneKit, RoomDriver>

/** Room's lane keys, page sizes, operation recorder and frame reader, which
 *  `backendPlane()` hands a backend's Room driver: a backend package imports Room for
 *  types only, as a Broadcast-only app doesn't install it. */
type RoomPlaneKit = {
  encodeLaneKey(lane: RoomSubscriptionSource['lane']): string
  decodeLaneKey(key: string): LaneId
  everyMemberLaneKey(track: string): string
  everyTrackLaneKey(member: string): string
  CELL_PAGE_SIZE: number
  DIRECTORY_PAGE_SIZE: number
  cellSelection: typeof cellSelection
  retainedSelection: typeof retainedSelection
  OrderedSends: typeof OrderedSends
  PlannedOperations: typeof PlannedOperations
  SignRounds: typeof SignRounds
  OPERATION_COMMIT_LANE: LaneId
  reportLaneLost: typeof reportLaneLost
  isMessageLane: typeof isMessageLane
  publishedBytes: typeof publishedBytes
}

/** Each lane is its own ordering domain: one semantic, one control, one demand, one per
 *  part of the room (`RoomPart`), one per member for inbox, and one per (member, track) for
 *  binary. */
type LaneId =
  | { kind: 'semantic' }
  | { kind: 'control' }
  | { kind: 'demand' }
  | { kind: 'part'; name: string }
  | { kind: 'binary'; member: string; track: string }
  | { kind: 'inbox'; member: string }

/** Subscribe-only: every binary commit of `member`, each with the seq of
 *  its own (member, track) lane. */
type EveryTrackLane = { kind: 'binary-all'; member: string }

/** Subscribe-only: every binary commit on `track`, of any member, each with the
 *  seq of its own (member, track) lane. */
type EveryMemberLane = { kind: 'binary-track'; track: string }

/** Subscribe-only: the presence its incarnation's servers relay, which no
 *  commit carries and nothing stores. */
type PresenceLane = { kind: 'presence' }

type RoomHead = {
  /** The `rev` of the exchange that wrote this head, which the exchange's caller
   *  minted. Compared for equality only. */
  rev: string
  currentInc: string | null
  state: 'open' | 'closing' | 'closed'
  config: Uint8Array
  /** Closing only. The head exchange mints `until` from authority time and returns the
   * stored head; this lease alone authorizes closing-control commit and finalization. */
  closeLease?: { id: string; until: number }
  /** Authority time at which the head lapses and reads as absent. */
  expiresAt?: number
}

/** What a head exchange expects the stored head to be. Drivers compare-exchange; core is
 *  the only writer and decides every transition. */
type HeadExpectation =
  | { form: 'absent' }
  /** At `rev`, with each of `cells` in its incarnation as it was read. */
  | { form: 'rev'; rev: string; cells?: CellExpectation[] }
  /** At `rev`, closing, and the close lease has lapsed. */
  | { form: 'takeover'; rev: string }
  /** At `rev`, closing under `lease`. */
  | { form: 'finalize'; rev: string; lease: string }

type HeadNext = {
  head: {
    /** A random id minted for this attempt, which the store keeps as the head's `rev`:
     *  never repeating under the room's id, it lets an exchange that expects a head meet
     *  that head and no later one, whatever the store's clock does. */
    rev: string
    currentInc: string | null
    state: RoomHead['state']
    config: Uint8Array
    closeLease?: { id: string; durationMs: number }
  }
  /** The head lapses `ttlMs` after this exchange. */
  ttlMs?: number
  /** Counted in the head's `currentInc` within the exchange: a create counts its
   *  incarnation's hold counters with its head. */
  counts?: CellCount[]
}

/** The incarnation a call names is no longer the head's open one: Room's one refusal for
 *  a room that closed or was recreated. */
type StaleIncarnation = { kind: 'stale-incarnation' }

type HeadExchangeResult =
  | { kind: 'committed'; head: RoomHead }
  | {
      kind: 'conflict'
      current: RoomHead | null
    }

/** What a write keeps of a payload, as its size goes: `delivered`, a commit that hands it
 *  to the lane's subscribers; `stored`, also a record of its own that a later read takes
 *  (a DM's reply, a leave's handoff). */
type CommitKept = 'delivered' | 'stored'

/** `bytes: null` deletes the cell. With `lapsesInMs`, the cell lapses that long after the
 *  write, by the authority's clock (at once where it is negative): it stays there, and a
 *  read lists it among `lapsed`. A write without it leaves a cell that never lapses. */
type CellMutation = { key: string; bytes: Uint8Array | null; lapsesInMs?: number }

/** For each cell under `of` it returns, a read also reads the cell `reference` + that key
 *  past `of` and, where that cell is there, the cell `target` + its bytes, in the same
 *  turn: a reference the driver follows without decoding a cell. */
type CellsBeside = { of: string; reference: string; target: string }

type CellSelector = ({ keys: string[] } | { prefix: string }) & { beside?: CellsBeside }
type CellSelection = ({ kind: 'keys'; keys: string[] } | { kind: 'prefix'; prefix: string }) & {
  beside: CellsBeside | undefined
}

function cellSelection(sel: CellSelector): CellSelection {
  const { beside } = sel
  if (hasKey(sel, 'keys')) return { kind: 'keys', keys: sel.keys, beside }
  return { kind: 'prefix', prefix: sel.prefix, beside }
}

/** The cells found, each with its version, and the authority time of the read; or the
 *  incarnation is no longer the head's. A write gives each cell it writes a version that
 *  cell never had in its incarnation. */
type CellsRead =
  | {
      kind: 'read'
      cells: Map<string, Uint8Array>
      versions: Map<string, string>
      now: number
      /** The keys of the cells found that lapsed before `now` (`CellMutation`). */
      lapsed: Set<string>
      /** With `beside`: by the key of each cell under `of` whose reference is there, the
       *  cell it names, `null` where that cell is absent. */
      beside?: Map<string, Uint8Array | null>
    }
  | StaleIncarnation

/** A cell still at the version read; `null`: still absent. */
type CellExpectation = { key: string; version: string | null }

/** A counter cell's bytes are this as JSON; `changedAt` is the authority
 *  time its value last changed. */
type CellCounter = { value: number; changedAt: number }

/** Adds `delta` to a counter cell. An absent counter stays absent, unless
 *  `create` makes it at `delta`. */
type CellCount = { key: string; delta: number; create?: true }

/** Commits only while every expectation holds: applies the mutations and
 *  the counts, which never conflict. */
type CellsExchange = { expect: CellExpectation[]; mutations: CellMutation[]; counts?: CellCount[] }

/** A committed exchange returns each counted counter as it left it. */
type CellsExchangeResult =
  | { kind: 'committed'; counters: Map<string, CellCounter> }
  | { kind: 'conflict' }
  | StaleIncarnation

/** Cells a commit requires, checked in its atomic step: each of `keys` is there, and with
 *  `beside`, each of them under `of` has a reference whose target is there. A commit that
 *  finds one that doesn't hold is `stale-cell`, with its key. */
type RequiredCells = { keys: string[]; beside?: CellsBeside }

/** `owner`: with `retain`, the member the frame is from;
 *  `dropMemberLanes()` of that member drops it. */
type CommitOptions = {
  lossy?: boolean
  retain?: boolean
  owner?: string
  closingLease?: string
  required?: RequiredCells
}

type RetainedFrame = OrderingInfo & { payload: Uint8Array }

/** One member's binary lanes, or one track's across members. */
type RetainedOf = { member: string } | { track: string }

function retainedSelection(of: RetainedOf): EveryTrackLane | EveryMemberLane {
  if (hasKey(of, 'member')) return { kind: 'binary-all', member: of.member }
  return { kind: 'binary-track', track: of.track }
}

/** A room's listing: the incarnation it is listed under, at the version its last put
 *  wrote. A put writes a new version each time, which no earlier put of any room wrote,
 *  so a delete given the version it read deletes nothing a put wrote since. */
type DirectoryEntry = { roomId: string; incTag: string; version: string }

type DirectoryPage = { entries: DirectoryEntry[]; cursor?: string }

type CommitAccepted = {
  kind: 'accepted'
  seq: number
  timestamp: number
  /** An inbox or control commit's one at-most-once handoff that never retries; a
   *  rejection means the handoff was lost. Other commits have none. */
  delivery?: Promise<void>
  /** A private message that no server's subscription heard, where the backend can tell. */
  unheard?: true
}

/** Why a commit was refused: the incarnation isn't open (or its closing lease lapsed), or
 *  a cell it requires doesn't hold (`RequiredCells`). */
type StaleCommit = StaleIncarnation | { kind: 'stale-cell'; key: string }

// A lossy commit did not reach the authority, so it took no sequence number.
type DroppedCommit = { kind: 'dropped' }
/** A lossy commit that a newer one of its lane replaced before it reached the authority:
 *  it has the newer one's receipt, and a refusal of the newer one refuses it too. */
type ReplacedCommit = { kind: 'replaced'; seq: number; timestamp: number }
type CommitResult = CommitAccepted | StaleCommit | DroppedCommit | ReplacedCommit

/** What an operation's plan reads, the room's state as the operation found
 *  it, and the writes it records. */
type OperationTx = {
  readonly now: number
  cell(key: string): Uint8Array | undefined
  /** Whether the cell `key` is there and lapsed before `now` (`CellMutation`). */
  lapsed(key: string): boolean
  write(mutation: CellMutation): void
  count(count: CellCount): void
  /** Deletes every cell under `prefix`, before the operation's writes. */
  dropPrefix(prefix: string): void
  /** Forgets `member`'s inbox and binary lanes, their order and their retained frames,
   *  and the semantic lane's retained frame while `member` owns it, as the executor
   *  finds it when it applies the operation. */
  dropMemberLanes(member: string): void
  /** Commits `payload` on the control lane; once per operation. */
  commit(payload: Uint8Array): void
  /** Writes an expiring cell: once `ttlMs` has passed since this write, no read returns
   *  it and the backend deletes it, with or without a server on the room. It is read only
   *  by `readExpiringCells()`: neither a plan nor a cell read sees it. */
  writeExpiring(cell: ExpiringCell): void
}

type ExpiringCell = { key: string; bytes: Uint8Array; ttlMs: number }

/** The expiring cells of the keys read that haven't expired. */
type ExpiringCellsRead = { kind: 'read'; cells: Map<string, Uint8Array> } | StaleIncarnation

/** The lapsing cell a server keeps in a room, as it writes it. */
type KeptCell = { key: string; bytes: Uint8Array; lapsesInMs: number }

/** A server's check-in with a room: what it keeps there, and what it asks. */
type CheckIn = {
  /** Written again, lapsed or not, while it is there. */
  keep?: KeptCell
  /** The cells to read. */
  keys: string[]
  /** The prefix whose lapsed cells to name. */
  lapsing: string
}

/** All at one authority time, once the server's cell was written. */
type CheckedIn =
  | {
      kind: 'checked-in'
      /** Whether the cell to keep was there. */
      kept: boolean
      head: RoomHead
      cells: Map<string, Uint8Array>
      /** The keys of the lapsed cells under `lapsing`. */
      lapsed: Set<string>
      /** The control lane's last seq, 0 before its first. */
      controlSeq: number
      now: number
    }
  | StaleIncarnation

/** A pure plan, by the name a Cloudflare room authority runs it by. Its
 *  args and value cross an RPC there. */
type RoomOperation<Name extends string, Args, Value> = {
  readonly name: Name
  plan(tx: OperationTx, args: Args): Value
}

/** What an operation checks before it is sent. */
type OperationOptions = {
  /** Checked before the operation is sent: one no longer wanted isn't, and rejects. */
  wanted?: () => boolean
}

/** What a join waits for before it applies. */
type JoinOperationOptions = OperationOptions & {
  /** The member's inbox, which delivers before the join applies: a member's join is
   *  visible only once its private messages reach it. Cloudflare registers the
   *  inbox in the join's own transaction. */
  inbox: { member: string; ready: Promise<void> }
}

/** An operation that ran: its plan's value, each counted counter as it left it, and its commit. */
type OperationResult<Value> =
  | { kind: 'done'; value: Value; counters: Map<string, CellCounter>; commit?: CommitAccepted }
  | StaleIncarnation

/** The lane a commit lands on, in `inc` of `roomId`. */
type CommitTarget = { roomId: string; inc: string; lane: LaneId }

type RoomSubscriptionSource = {
  roomId: string
  inc: string
  lane: LaneId | EveryTrackLane | EveryMemberLane | PresenceLane
  /** Set where a member's admission opens its inbox: the caller promises to
   *  send the operation that carries the inbox (`JoinOperationOptions.inbox`)
   *  or to unsubscribe it, so a driver that registers the inbox in that
   *  operation sends no registration of its own. */
  registeredBy?: 'operation'
}

/** Who is there, one sign of life per server for all its rooms: for a backend that isn't
 *  told when a server is gone. */
type ServerSigns = {
  /** This server, as `watch()` names it. */
  readonly server: string
  /** Shows that this server is there, until the returned function is called. */
  show(): () => void
  /** Calls `gone` each time `server` is found without a sign of life, until the returned
   *  function is called. A guess: it may be back. */
  watch(server: string, gone: () => void): () => void
}

/** `bytes`: what it counts as while it waits. `step` can run more than once, `send` runs once. */
type SteppedMessage<Done, Sent> = {
  bytes: () => number
  step: () => Promise<Done>
  send: (done: Done) => Promise<Sent>
}

/** What a backend implements for Room: durable heads, cells, lanes and retained frames,
 *  and lane subscriptions. `ARCHITECTURE.md`, "Implementing a backend", says which of its
 *  writes are atomic and which stand alone. It subscribes as a Broadcast driver does; an
 *  incarnation that isn't open is a refusal. */
type RoomDriver = SubscriptionDriver<RoomSubscriptionSource> & {
  // Only of a backend that finds out itself when a server is gone, and then removes what it
  // hosted. On any other, a server that died is gone about four check-ins
  // later, once its lease and the lease's last call lapsed.
  /** How often a server with a room open checks in, which renews its lease and repairs what
   *  it missed: 30 s where the backend doesn't say. */
  readonly checkInMs?: number
  /** This server's name, which its leases and its demand carry, undefined where it can't
   *  host. It holds no `:`, which separates the parts of a cell's key. */
  serverName?(): string | undefined
  /** Whether the backend closes a room itself, once nothing held it for its timeout: then
   *  an open room's head never lapses. */
  readonly closesUnheld?: true
  readonly signs?: ServerSigns
  /** The bytes a commit's payload has at most, as long as nothing of it is stored. */
  readonly maxMessageBytes: number
  readHead(roomId: string): Promise<RoomHead | null>
  compareExchangeHead(roomId: string, expected: HeadExpectation, next: HeadNext): Promise<HeadExchangeResult>
  readCells(roomId: string, inc: string, sel: CellSelector): Promise<CellsRead>
  readExpiringCells(roomId: string, inc: string, keys: readonly string[]): Promise<ExpiringCellsRead>
  /** Keeps the server's cell and answers what it asks, in one call while `inc` is open. */
  checkIn(roomId: string, inc: string, request: CheckIn): Promise<CheckedIn>
  /** The cells under `prefix`, a bounded page at a time, each page read at once:
   *  - The whole read has one order, which keeps the keys sharing the
   *    prefix's next `:`-ended segment together (key order on Redis and
   *    Cloudflare). No key comes twice.
   *  - A key present for the whole read comes.
   *  - A key written during the read, and kept, comes if the order puts it after
   *    every key returned before the write. Any other key written or removed
   *    during the read may or may not come.
   *  - A `stale-incarnation` page is the last. */
  readCellPages(roomId: string, inc: string, prefix: string, beside?: CellsBeside): AsyncIterable<CellsRead>
  compareExchangeCells(roomId: string, inc: string, exchange: CellsExchange): Promise<CellsExchangeResult>
  /** Runs `operation`'s plan while `inc` is open, and applies the writes
   *  of the run it validates:
   *  - The plan may run more than once. Redis runs it in this process, again after
   *    a run read a cell it hadn't read yet, and again from the start when a cell
   *    it read changed before the writes applied. Cloudflare and memory run it
   *    once, where the room's state lives.
   *  - In a run, a cell the executor hasn't read yet reads as absent.
   *  - `tx.cell()` reads the state the operation found, never the run's own writes.
   *  - Only the validated run's writes are applied, all at once; none if the plan throws.
   *  - The commit's delivery comes after the writes, separately
   *    (`CommitAccepted.delivery`).
   *  Each of Room's operations has a name, which types its args and its
   *  value (`OperationOf<N>`). */
  runOperation<N extends OperationName>(
    roomId: string,
    inc: string,
    operation: OperationOf<N>,
    args: OperationArgs[N],
    options?: OperationOptions,
  ): Promise<OperationResult<OperationValue[N]>>
  /** Runs `join` as `runOperation()` does, once the member's inbox delivers
   *  (`options.inbox`), and not at all if it never does. */
  runJoin(
    roomId: string,
    inc: string,
    join: OperationOf<'join'>,
    args: OperationArgs['join'],
    options: JoinOperationOptions,
  ): Promise<OperationResult<OperationValue['join']>>
  /** Keeps `payload` past the call only as a copy: the caller reuses its bytes. */
  commitLane(target: CommitTarget, payload: Uint8Array, opts?: CommitOptions): Promise<CommitResult>
  /** A message whose call has a step in the room before its commit: the commits start in the order
   *  of the calls. Where the store can be away for a moment, a step that didn't run for it runs
   *  again once it is back, as the commit then does. */
  sendAfterStep?<Done, Sent>(roomId: string, message: SteppedMessage<Done, Sent>): Promise<Sent>
  /** For a backend without `sendAfterStep()` whose calls keep their order: itself as a message's
   *  step calls it, where each call that finds the store away waits for it and goes again. */
  readonly forSteps?: RoomDriver
  /** Hands `payload` to the subscribers of `inc`'s presence lane while `inc` is
   *  open, keeping it only as a copy: it writes nothing, keeps no order between
   *  senders, and may lose it: the `seq` its subscribers get tells neither a loss
   *  nor an order. Rejects when it couldn't hand `payload` on: Room retries once,
   *  then waits for another change or request. */
  relay(roomId: string, inc: string, payload: Uint8Array): Promise<void>
  /** Throws the `ChannelOverflowError` the write of `payload` on `lane` that `kept` names
   *  rejects with, and returns otherwise: the store's size rule for that write, for a
   *  call that must know it before it writes anything else. */
  assertCommittable(lane: LaneId, payload: Uint8Array, kept: CommitKept): void
  /** The lane's last commit's seq; null before its first, or once its incarnation or
   *  member is gone. Exact for control lanes; block-reserving backends may return a
   *  higher reserved seq after a restart. */
  readLaneOrder(roomId: string, inc: string, lane: LaneId): Promise<{ seq: number } | null>
  readRetained(roomId: string, inc: string, lane: LaneId): Promise<RetainedFrame | null>
  /** The lanes holding a retained frame; with `of`, only that member's or that track's
   *  binary lanes, at a cost of their count. */
  listRetained(roomId: string, inc: string, of?: RetainedOf): Promise<LaneId[]>
  /** Drops what incarnation `inc` left, which its caller read as one no
   *  head names, and nothing while the live head names it: the caller's
   *  read may come before a turn that named it. */
  dropIncarnation(roomId: string, inc: string): Promise<void>
  /** Lists `roomId` under `incTag` at a new version, due at `checkAt` (authority ms)
   *  and no sooner than `minDelayMs` from the authority's now; an entry due at Infinity
   *  is never due. Where the heads are the listing (memory), it only schedules the
   *  check: of the tag the live head names, or, while it names none, of a tag the next
   *  head exchange keeps if it names it. */
  directoryPut(roomId: string, incTag: string, checkAt: number, minDelayMs: number): Promise<void>
  /** Deletes `roomId`'s entry while it is at `version`, the version a list, a due read or
   *  a get read: once a put wrote it again, nothing. Where the heads are the listing
   *  (memory), the room's checks; where its authority keeps it (Cloudflare), what its
   *  region's directory shows of a version the authority moved past. */
  directoryDelete(roomId: string, version: string): Promise<void>
  /** `roomId`'s entry, if it is listed; where the heads are the listing,
   *  its live head's incarnation. */
  directoryGet(roomId: string): Promise<Omit<DirectoryEntry, 'roomId'> | undefined>
  directoryList(prefix: string, cursor?: string): Promise<DirectoryPage>
  /** Up to a page of the entries due at the authority's now, earliest first; an entry
   *  stays due until it is put again or deleted. */
  directoryDue(): Promise<DirectoryEntry[]>
}
