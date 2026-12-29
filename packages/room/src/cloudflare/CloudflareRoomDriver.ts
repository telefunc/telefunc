/// <reference types="@cloudflare/workers-types" />
export { CloudflareRoomDriver }

import type {
  CellsExchange,
  CellsExchangeResult,
  CellSelector,
  CellsBeside,
  CellsRead,
  CheckIn,
  CheckedIn,
  CommitAccepted,
  CommitOptions,
  CommitTarget,
  CommitResult,
  DirectoryEntry,
  DirectoryPage,
  DroppedCommit,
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
  ReplacedCommit,
  RetainedFrame,
  RetainedOf,
  RoomDriver,
  RoomHead,
  RoomSubscriptionSource,
  ExpiringCellsRead,
} from '../backend/contract.js'
import type { BackendReceiver, CloudflarePlaneKit, DriverAttempt, Invoke, OrderingInfo } from 'telefunc/__internal'
import {
  CLOUDFLARE_BUCKETS,
  ChannelOverflowError,
  currentCloudflareHostKey,
  currentCloudflareMember,
  markHandled,
} from 'telefunc/__internal'
import type { AcceptedCommitWire, CommitWire, OperationWire } from './RoomAuthority.js'
import { currentRoomSessionSubscriptions } from './RoomSessionSubscriptions.js'
import {
  ROOM_JOIN_DEADLINE_MS,
  encodeOperationCall,
  openRegionDirectory,
  openRoomAuthority,
  type CloudflareRoomAuthorityStub,
} from './objects.js'
import { operationRequest } from '../server/store/roomOperations.js'
import { compareCodePoints } from '../utils/SortedIds.js'
import { assert } from '../utils/assert.js'
import { OPERATION_COMMIT_LANE, beforeOperation } from '../backend/operation.js'

/** Authority calls from a session DO use its ordered line. Other callers use the authority stub. */
class CloudflareRoomDriver implements RoomDriver {
  readonly maxMessageBytes = CLOUDFLARE_MESSAGE_MAX_BYTES
  private readonly getNamespace: CloudflarePlaneKit['getNamespace']
  private readonly locationFallback: string

  constructor({ getNamespace, locationFallback }: CloudflarePlaneKit) {
    this.getNamespace = getNamespace
    this.locationFallback = locationFallback
  }

  hostKey(): string {
    return currentCloudflareHostKey()
  }

  subscribe(source: RoomSubscriptionSource, receiver: BackendReceiver): DriverAttempt {
    const subscriptions = currentRoomSessionSubscriptions()
    assert(subscriptions !== null) // `hostKey()` refused a subscribe outside a session
    return subscriptions.subscribe(source, receiver)
  }

  async readHead(roomId: string): Promise<RoomHead | null> {
    return this.call(roomId, (authority) => authority.readHead())
  }

  async compareExchangeHead(roomId: string, expected: HeadExpectation, next: HeadNext): Promise<HeadExchangeResult> {
    const place = { roomId, bucket: this.bucketHere() }
    return this.call(
      roomId,
      (authority) => authority.compareExchangeHead(expected, next, place),
      next.head.config.byteLength,
    )
  }

  async readCells(roomId: string, inc: string, sel: CellSelector): Promise<CellsRead> {
    return this.call(roomId, (authority) => authority.readCells(inc, sel))
  }

  /** From a session, with the routes it holds there, over no link of its own: the
   *  authority of an idle room sleeps again at once. */
  async checkIn(roomId: string, inc: string, request: CheckIn): Promise<CheckedIn> {
    const session = currentRoomSessionSubscriptions()
    if (session !== null) return session.checkIn(roomId, inc, request)
    const { checked } = await this.stub(roomId).checkIn(inc, request, [])
    return checked
  }

  async readExpiringCells(roomId: string, inc: string, keys: readonly string[]): Promise<ExpiringCellsRead> {
    return this.call(roomId, (authority) => authority.readExpiringCells(inc, keys))
  }

  async *readCellPages(roomId: string, inc: string, prefix: string, beside?: CellsBeside): AsyncGenerator<CellsRead> {
    let cursor: string | undefined
    do {
      const page = await this.call(roomId, (authority) => authority.readCellPage(inc, prefix, cursor, beside))
      yield page
      if (page.kind === 'stale-incarnation') return
      cursor = page.cursor
    } while (cursor !== undefined)
  }

  async compareExchangeCells(roomId: string, inc: string, exchange: CellsExchange): Promise<CellsExchangeResult> {
    let bytes = 0
    for (const mutation of exchange.mutations) bytes += mutation.bytes?.byteLength ?? 0
    return this.call(roomId, (authority) => authority.compareExchangeCells(inc, exchange), bytes)
  }

  async commitLane(target: CommitTarget, payload: Uint8Array, opts?: CommitOptions): Promise<CommitResult> {
    const session = currentRoomSessionSubscriptions()
    const { lane } = target
    // Through a session's link, a view would carry its whole buffer across Workers RPC
    // and keep it while it waits.
    let committing: Promise<CommitWire | DroppedCommit | ReplacedCommit>
    if (session) committing = session.commitLane([target, new Uint8Array(payload), opts])
    else committing = this.stub(target.roomId).commitLane(target, payload, opts)
    const wire = await rowLimited(committing)
    if (wire.kind !== 'accepted') return wire
    return acceptedCommit(lane, wire)
  }

  /** Through the session's link as a commit goes, so a member's
   *  presence follows its join. */
  async relay(roomId: string, inc: string, payload: Uint8Array): Promise<void> {
    return this.call(roomId, (authority) => authority.relayPresence(inc, payload), payload.byteLength)
  }

  /** A delivered payload is handed on and kept in no row, or in chunks of up to 1.5 MB
   *  where it is retained, so the authority's SQLite row limit doesn't bound it. A stored
   *  one is kept in rows that would hold it over that limit: a DM reply's cell, and a
   *  leave's handoff row and expiring cell. Any other row over the limit is refused
   *  inside its write's transaction (`rowLimited()`). */
  assertCommittable(_lane: LaneId, payload: Uint8Array, kept: CommitKept): void {
    if (kept === 'delivered' || payload.byteLength <= CLOUDFLARE_PAYLOAD_MAX_BYTES) return
    throw new ChannelOverflowError(
      `Telefunc's Cloudflare backend takes a Room value of ${CLOUDFLARE_PAYLOAD_MAX_BYTES} bytes at most, and this one has ${payload.byteLength}`,
    )
  }

  async runOperation<N extends OperationName>(
    roomId: string,
    inc: string,
    operation: OperationOf<N>,
    args: OperationArgs[N],
    options?: OperationOptions,
  ): Promise<OperationResult<OperationValue[N]>> {
    await beforeOperation(options)
    const { call, bytes } = encodeOperationCall(operationRequest(operation, args))
    const answer = await this.call(roomId, (authority) => authority.runOperation(inc, call), bytes)
    return operationResult(operation.name, answer)
  }

  /** As `runOperation()`. A join that waits for this session's inbox of its
   *  member, which the join registers, carries the inbox's exact route instead,
   *  which the authority registers in the join's own transaction: the inbox's
   *  one write, so both or neither hold. */
  async runJoin(
    roomId: string,
    inc: string,
    join: OperationOf<'join'>,
    args: OperationArgs['join'],
    options: JoinOperationOptions,
  ): Promise<OperationResult<OperationValue['join']>> {
    const session = currentRoomSessionSubscriptions()
    const inbox = session?.attemptOf(roomId, inc, { kind: 'inbox', member: options.inbox.member })
    if (session === null || inbox?.registeredByOperation !== true) {
      return await this.runOperation<'join'>(roomId, inc, join, args, options)
    }
    const deadline = Date.now() + ROOM_JOIN_DEADLINE_MS
    const carrying = session.runCarrying(inbox, args, { deadline, wanted: options.wanted })
    return operationResult(join.name, await rowLimited(carrying))
  }

  async readLaneOrder(roomId: string, inc: string, lane: LaneId): Promise<OrderingInfo | null> {
    return this.call(roomId, (authority) => authority.readLaneOrder(inc, lane))
  }

  async readRetained(roomId: string, inc: string, lane: LaneId): Promise<RetainedFrame | null> {
    return this.call(roomId, (authority) => authority.readRetained(inc, lane))
  }

  async listRetained(roomId: string, inc: string, of?: RetainedOf): Promise<LaneId[]> {
    return this.call(roomId, (authority) => authority.listRetained(inc, of))
  }

  async dropIncarnation(roomId: string, inc: string): Promise<void> {
    return this.call(roomId, (authority) => authority.dropIncarnation(inc))
  }

  // A room's listing is kept by its own authority, which lists what its head lists, with
  // the head's exchange, and sends it to its region's directory for `Room.list()`: a put
  // or a delete sends it and waits for the directory.

  async directoryPut(roomId: string): Promise<void> {
    return this.call(roomId, (authority) => authority.directoryShow())
  }

  async directoryDelete(roomId: string, version: string): Promise<void> {
    return this.call(roomId, (authority) => authority.directoryShow(version))
  }

  async directoryGet(roomId: string): Promise<Omit<DirectoryEntry, 'roomId'> | undefined> {
    return this.call(roomId, (authority) => authority.directoryGet())
  }

  async directoryList(prefix: string, cursor?: string): Promise<DirectoryPage> {
    const namespace = this.getNamespace()
    const pages = await Promise.all(
      CLOUDFLARE_BUCKETS.map((bucket) => openRegionDirectory(namespace, bucket).list(prefix, cursor)),
    )
    return mergeRegionPages(pages)
  }

  /** Never any: each room's authority settles its own listing, and finishes a
   *  close its closer stopped, on its alarm. */
  async directoryDue(): Promise<DirectoryEntry[]> {
    return []
  }

  private call<T>(roomId: string, invoke: Invoke<CloudflareRoomAuthorityStub, T>, bytes?: number): Promise<T> {
    const session = currentRoomSessionSubscriptions()
    if (session === null) return rowLimited(invoke(this.stub(roomId)))
    return rowLimited(session.callAuthority(roomId, invoke, { bytes }))
  }

  /** A room's authority, which the call that creates it places in `bucketHere()`. */
  private stub(roomId: string): CloudflareRoomAuthorityStub {
    return openRoomAuthority(this.getNamespace(), roomId, this.bucketHere())
  }

  /** The bucket of the session this call runs in, else `locationFallback`:
   *  a cron or queue handler has none. */
  private bucketHere(): string {
    return currentCloudflareMember()?.bucket ?? this.locationFallback
  }
}

/** The row limit of a Durable Object's SQLite storage, workerd's `MAX_ROW_LENGTH`
 *  (https://github.com/cloudflare/workerd/blob/v1.20261110.1/src/workerd/util/sqlite.h#L78):
 *  the length of a row's whole record, its header and every column. */
const CLOUDFLARE_ROW_MAX_BYTES = 8 * 1024 * 1024 + 34
/** The most a row `assertCommittable()` guards holds besides its payload, as SQLite
 *  records it: a DM reply's cell, of an 11-byte header, the incarnation (a UUID, 36
 *  bytes), its key (`ack:<member>:<ack>`, two UUIDs, 77 bytes) and its version (8 bytes
 *  at most). A leave's handoff row holds 77 bytes besides its record, and its expiring
 *  cell 98 besides the departing record, whose size `departingMeta()` limits. */
const CLOUDFLARE_ROW_BESIDES_PAYLOAD_MAX_BYTES = 132
const CLOUDFLARE_PAYLOAD_MAX_BYTES = CLOUDFLARE_ROW_MAX_BYTES - CLOUDFLARE_ROW_BESIDES_PAYLOAD_MAX_BYTES

/** Workers RPC refuses a call of over 32 MiB, and a message goes from its session to the
 *  room and on to the other sessions with what says where to. */
const CLOUDFLARE_MESSAGE_MAX_BYTES = 31 * 1024 * 1024

/** `call`, with the authority's refusal of a row over the limit as
 *  `ChannelOverflowError`: its transaction rolled back, so the call wrote nothing. */
async function rowLimited<T>(call: Promise<T>): Promise<T> {
  try {
    return await call
  } catch (error) {
    if (!(error instanceof Error && error.message.endsWith(': SQLITE_TOOBIG'))) throw error
    throw new ChannelOverflowError(
      `Telefunc's Cloudflare backend takes a stored row of ${CLOUDFLARE_ROW_MAX_BYTES} bytes at most, with its key, and this call's is longer`,
      { cause: error },
    )
  }
}

/** An inbox or control commit's receipt comes once its delivery was handed off: its
 *  delivery rejects with why it was lost, if it was, for its committer to await. */
function acceptedCommit(lane: LaneId, { seq, timestamp, lost }: AcceptedCommitWire): CommitAccepted {
  const receipt: CommitAccepted = { kind: 'accepted', seq, timestamp }
  if (lane.kind !== 'inbox' && lane.kind !== 'control') return receipt
  if (lost === undefined) receipt.delivery = Promise.resolve()
  else receipt.delivery = markHandled(Promise.reject(new Error(lost)))
  return receipt
}

/** One page of the regions' pages, in code point order. A region that has more past
 *  its page may list a room before another region's later entries, so the page ends
 *  where the first such region's does. */
function mergeRegionPages(pages: DirectoryPage[]): DirectoryPage {
  const cursors: string[] = []
  for (const page of pages) {
    if (page.cursor !== undefined) cursors.push(page.cursor)
  }
  const cursor = cursors.sort(compareCodePoints)[0]
  const entries = pages
    .flatMap((page) => page.entries)
    .filter(({ roomId }) => cursor === undefined || compareCodePoints(roomId, cursor) <= 0)
    .sort((a, b) => compareCodePoints(a.roomId, b.roomId))
  if (cursor === undefined) return { entries }
  return { entries, cursor }
}

/** An operation's result as its authority answered it. */
function operationResult<Value>(name: OperationName, wire: OperationWire<Value>): OperationResult<Value> {
  // A later write of this session's on the member's inbox, as the removal that
  // rolls a failed join back, came first.
  if (wire.kind === 'overtaken') {
    throw new Error(`Cloudflare Room operation '${name}' was overtaken`)
  }
  if (wire.kind !== 'done') return wire
  const { value, counters, commit } = wire
  const done: OperationResult<Value> = { kind: 'done', value, counters }
  if (commit !== undefined) done.commit = acceptedCommit(OPERATION_COMMIT_LANE, commit)
  return done
}
