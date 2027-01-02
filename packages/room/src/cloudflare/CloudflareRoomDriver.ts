/// <reference types="@cloudflare/workers-types" />
export { CloudflareRoomDriver }

import type {
  CellsExchange,
  CellsExchangeResult,
  CellSelector,
  CellScan,
  CellsRead,
  StoreStep,
  CheckIn,
  CheckedIn,
  CommitAccepted,
  CommitOptions,
  CommitTarget,
  CommitResult,
  DirectoryEntry,
  DirectoryPage,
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
  RetainedFrame,
  RetainedOf,
  RoomDriver,
  RoomHead,
  RoomSubscriptionSource,
  ExpiringCellsRead,
} from '../backend/contract.js'
import type {
  BackendReceiver,
  CallOptions,
  CloudflarePlaneKit,
  DriverAttempt,
  Invoke,
  OrderingInfo,
} from 'telefunc/__internal'
import {
  CLOUDFLARE_BUCKETS,
  WaitingBytes,
  unansweredWrite,
  CallNotSent,
  NotRunError,
  isAway,
  ChannelOverflowError,
  currentCloudflareHostKey,
  currentCloudflareMember,
  markHandled,
} from 'telefunc/__internal'
import type { AcceptedCommitWire, OperationWire } from './RoomAuthority.js'
import { RoomCalls, currentRoomSession } from './RoomSession.js'
import {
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
  /** Half an hour: a room's authority hears from a server's connection when the server is
   *  gone. A check-in is for what neither of them could tell, as when both died at once. */
  readonly checkInMs = 30 * 60_000
  /** A room's authority does, on its alarm. */
  readonly closesUnheld = true
  readonly waitingBytes = new WaitingBytes()
  private readonly kit: CloudflarePlaneKit

  constructor(kit: CloudflarePlaneKit) {
    this.kit = kit
  }

  failure(error: unknown, kind: 'read' | 'write'): unknown {
    const message = "Telefunc can't reach the room's Durable Object."
    if (error instanceof CallNotSent) {
      if (error.reason === 'paused') return new NotRunError({ code: 'unavailable', message })
      if (error.reason === 'not connected') return new NotRunError({ code: 'unreachable', message })
    }
    if (!isAway(error)) return error
    if (kind === 'read') return new NotRunError({ code: 'unreachable', message })
    return unansweredWrite('call', 'unreachable', message)
  }

  hostKey(): string {
    return currentCloudflareHostKey()
  }

  /** The name its connections carry, by which a room's authority finds what it hosted. */
  serverName(): string | undefined {
    return currentCloudflareMember()?.hostKey
  }

  subscribe(source: RoomSubscriptionSource, receiver: BackendReceiver): DriverAttempt {
    const session = currentRoomSession()
    assert(session !== null) // `hostKey()` refused a subscribe outside a session
    return session.subscribe(source, receiver)
  }

  async readHead(roomId: string): Promise<RoomHead | null> {
    return this.call(roomId, (authority) => authority.readHead())
  }

  async compareExchangeHead(roomId: string, expected: HeadExpectation, next: HeadNext): Promise<HeadExchangeResult> {
    const place = { roomId, bucket: this.bucketHere() }
    return this.write(roomId, (authority) => authority.compareExchangeHead(expected, next, place), {
      bytes: next.head.config.byteLength,
    })
  }

  async readCells(roomId: string, inc: string, sel: CellSelector): Promise<CellsRead> {
    return this.call(roomId, (authority) => authority.readCells(inc, sel))
  }

  /** Over no link of its own: the authority of an idle room sleeps again at once. */
  async checkIn(roomId: string, inc: string, request: CheckIn): Promise<CheckedIn> {
    return this.call(roomId, (authority) => authority.checkIn(inc, request), { opensLink: false })
  }

  async readExpiringCells(roomId: string, inc: string, keys: readonly string[]): Promise<ExpiringCellsRead> {
    return this.call(roomId, (authority) => authority.readExpiringCells(inc, keys))
  }

  async *readCellPages({ roomId, inc, prefix, beside }: CellScan, read: StoreStep): AsyncGenerator<CellsRead> {
    let cursor: string | undefined
    do {
      const page = await read(() =>
        this.call(roomId, (authority) => authority.readCellPage(inc, prefix, cursor, beside)),
      )
      yield page
      if (page.kind === 'stale-incarnation') return
      cursor = page.cursor
    } while (cursor !== undefined)
  }

  async compareExchangeCells(roomId: string, inc: string, exchange: CellsExchange): Promise<CellsExchangeResult> {
    let bytes = 0
    for (const mutation of exchange.mutations) bytes += mutation.bytes?.byteLength ?? 0
    return this.write(roomId, (authority) => authority.compareExchangeCells(inc, exchange), { bytes })
  }

  async commitLane(
    target: CommitTarget,
    payload: Uint8Array,
    opts?: CommitOptions,
    until?: number,
  ): Promise<CommitResult> {
    // Through a link, a view would carry its whole buffer across Workers RPC and keep it
    // while it waits.
    const args: Parameters<RoomCalls['commitLane']>[0] = [target, new Uint8Array(payload), opts]
    const wire = await rowLimited(this.overLinks((calls) => calls.commitLane(args, until)))
    if (wire.kind !== 'accepted') return wire
    return acceptedCommit(target.lane, wire)
  }

  /** Through the session's link as a commit goes, so a member's
   *  presence follows its join. */
  async relay(roomId: string, inc: string, payload: Uint8Array): Promise<void> {
    return this.call(roomId, (authority) => authority.relayPresence(inc, payload), { bytes: payload.byteLength })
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
    const answer = await this.write(roomId, (authority) => authority.runOperation(inc, call), { bytes })
    return operationResult(answer)
  }

  /** As `runOperation()`. Where a join waits for this session's inbox of its member, the
   *  session takes the inbox as the join applies, so both or neither hold. */
  async runJoin(
    roomId: string,
    inc: string,
    join: OperationOf<'join'>,
    args: OperationArgs['join'],
    options: JoinOperationOptions,
  ): Promise<OperationResult<OperationValue['join']>> {
    const lane = { kind: 'inbox', member: options.inbox.member } as const
    const session = currentRoomSession()
    let answer: OperationWire<OperationValue['join']> | null = null
    if (session !== null) {
      answer = await rowLimited(session.runJoinWithInbox({ roomId, inc, lane }, args, options.wanted))
    }
    if (answer === null) return await this.runOperation<'join'>(roomId, inc, join, args, options)
    return operationResult(answer)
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

  async dropIncarnation(roomId: string, inc: string, step: StoreStep): Promise<void> {
    return step(() => this.write(roomId, (authority) => authority.dropIncarnation(inc)))
  }

  // A room's listing is kept by its own authority, which lists what its head lists, with
  // the head's exchange, and sends it to its region's directory for `Room.list()`: a put
  // or a delete sends it and waits for the directory.

  async directoryPut(roomId: string): Promise<void> {
    return this.write(roomId, (authority) => authority.directoryShow())
  }

  async directoryDelete(roomId: string, version: string): Promise<void> {
    return this.write(roomId, (authority) => authority.directoryShow(version))
  }

  async directoryGet(roomId: string): Promise<Omit<DirectoryEntry, 'roomId'> | undefined> {
    return this.call(roomId, (authority) => authority.directoryGet())
  }

  async directoryList(prefix: string, cursor?: string): Promise<DirectoryPage> {
    const namespace = this.kit.getNamespace()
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

  private call<T>(roomId: string, invoke: Invoke<CloudflareRoomAuthorityStub, T>, options?: CallOptions): Promise<T> {
    const session = currentRoomSession()
    if (session === null) return rowLimited(invoke(this.stub(roomId)))
    return rowLimited(session.callAuthority(roomId, invoke, options))
  }

  private write<T>(roomId: string, invoke: Invoke<CloudflareRoomAuthorityStub, T>, options?: CallOptions): Promise<T> {
    return this.call(roomId, invoke, { ...options, writes: true })
  }

  // A commit keeps its message id on the session's links, or on its own outside a session.
  private async overLinks<T>(run: (calls: RoomCalls) => Promise<T>): Promise<T> {
    const session = currentRoomSession()
    if (session !== null) return await run(session)
    const links = this.kit.openLinks()
    try {
      return await run(new RoomCalls({ links, bucket: this.bucketHere() }))
    } finally {
      links.close()
    }
  }

  /** A room's authority, which the call that creates it places in `bucketHere()`. */
  private stub(roomId: string): CloudflareRoomAuthorityStub {
    return openRoomAuthority(this.kit.getNamespace(), roomId, this.bucketHere())
  }

  /** The bucket of the session this call runs in, else `locationFallback`:
   *  a cron or queue handler has none. */
  private bucketHere(): string {
    return currentCloudflareMember()?.bucket ?? this.kit.locationFallback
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
function operationResult<Value>(wire: OperationWire<Value>): OperationResult<Value> {
  if (wire.kind !== 'done') return wire
  const { value, counters, commit } = wire
  const done: OperationResult<Value> = { kind: 'done', value, counters }
  if (commit !== undefined) done.commit = acceptedCommit(OPERATION_COMMIT_LANE, commit)
  return done
}
