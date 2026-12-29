export { JOIN, LEAVE, joinMember, evictMember, leaveCommits }

import type { JoinOperationOptions, OperationTx, RoomOperation } from '../../backend/contract.js'
import type { Departure, SizedCommit } from '../lanes/lanes.js'
import { OPERATION_COMMIT_LANE } from '../../backend/operation.js'
import type { RoomStore } from '../../backend/RoomStore.js'
import { isOpenIncarnation } from '../../backend/semantics.js'
import {
  joinOf,
  leaveCauseToWire,
  type MemberSnapshot,
  type RoomCtrlEnvelope,
  type WireLeaveCause,
} from '../../shared/protocol.js'
import type { HoldConfig, RoomMemberRecord, RoomIncarnation } from '../common/protocol.js'
import type { ParticipantMeta } from '../../types.js'
import { getBroadcastConfig } from 'telefunc/__internal'
import { replacedCause, type LeaveCause } from '../../shared/leaveCause.js'
import { assert } from '../../utils/assert.js'
import { memberMetaMutations } from './meta.js'
import { runOperation, settledOperation } from './operations.js'
import { encodeRoomRecord, memberRecordOf } from '../lanes/lanes.js'
import { afterHoldChange, holdDelta, type HoldDelta } from '../lifecycle/hold.js'
import { ROOM_DEPARTING_RECORD_MAX_BYTES, ROOM_DEPARTING_RECORD_MS } from '../common/constants.js'
import {
  departingCellKey,
  dmReplyCellPrefix,
  identityCellKey,
  leaseMemberCellKey,
  memberCellKey,
  memberLeaseCellKey,
  memberMetaCellPrefix,
  uniqueCellKey,
} from './cells.js'
import { leaseHosting, runHosted, type LeaseState, type RoomLease } from './RoomLease.js'

// A member's cells: written with its join under a lease, removed with its
// leave, each one operation.

type JoinArgs = {
  lease: LeaseState
  hold: HoldConfig | null
  join: Extract<RoomCtrlEnvelope, { __r: 'join' }>
  /** Joins only while no other unique join's member has its identity, but one of `replaces`. */
  unique: boolean
  /** Who leaves as it joins. */
  replaces: LeaveArgs[]
}

/** By how much a join changed the room's holds. */
type Joined = { holds: number }

/** A join: whom it replaces leaves, then the member's record under the lease, its mark,
 *  its meta's keys and identity marker, and its join event, which names who left; a
 *  non-hidden member holds the room. `'lease-lost'` once the lease ended;
 *  `'identity-taken'` where another unique join's member has the identity. */
const JOIN: RoomOperation<'join', JoinArgs, Joined | 'lease-lost' | 'identity-taken'> = {
  name: 'join',
  plan(tx, { lease, hold, join, unique, replaces }) {
    const leaseWrites = leaseHosting(lease, tx)
    if (leaseWrites === null) return 'lease-lost'
    for (const mutation of leaseWrites) tx.write(mutation)
    const { id, joinedAt, identity, hidden } = join
    const record: RoomMemberRecord = { joinedAt, metaSeq: 0, metaGen: 0, session: lease.id }
    const leaving = replaces.flatMap((leave) => {
      const member = storedMember(tx, leave.id)
      if (member === null) return []
      return [{ leave, member }]
    })
    if (unique) {
      assert(identity !== undefined)
      const taken = tx.cell(uniqueCellKey(identity)) !== undefined
      if (taken && !leaving.some(({ member }) => member.unique)) return 'identity-taken'
      record.unique = true
    }
    for (const { leave, member } of leaving) removeMember(tx, member, leave)
    if (identity !== undefined) record.identity = identity
    if (hidden) record.hidden = true
    tx.write({ key: memberCellKey(id), bytes: encodeRoomRecord(record) })
    tx.write({ key: leaseMemberCellKey(lease.id, id), bytes: new Uint8Array() })
    tx.write({ key: memberLeaseCellKey(id), bytes: cellTextEncoder.encode(lease.id) })
    for (const mutation of memberMetaMutations(id, join.meta)) tx.write(mutation)
    if (identity !== undefined) {
      tx.write({ key: identityCellKey(identity, id), bytes: new Uint8Array() })
      if (unique) tx.write({ key: uniqueCellKey(identity), bytes: new Uint8Array() })
    }
    let holds = 0
    if (!hidden) holds++
    for (const { member } of leaving) if (!member.hidden) holds--
    for (const count of joinHold({ hold, hidden, holds }).counts) tx.count(count)
    const event = { ...join }
    if (leaving.length > 0) event.replaces = leaving.map(({ leave }) => leave.id)
    tx.commit(encodeRoomRecord(event))
    return { holds }
  },
}

/** `meta`: the member's, where who removes it knows it and it isn't too large. `replaced`:
 *  the join that removes it takes its place. */
type LeaveArgs = { id: string; meta?: ParticipantMeta; cause: WireLeaveCause; replaced?: true }

/** A leave: the member's record, identity marker, lease mark, meta, DM replies,
 *  lanes and the frames it retained go, with its leave event, and its departing
 *  record is written. Null once the member was gone; else whether it was
 *  hidden, as a hidden one held nothing. */
const LEAVE: RoomOperation<'leave', LeaveArgs & { hold: HoldConfig | null }, { hidden: boolean } | null> = {
  name: 'leave',
  plan(tx, { hold, ...leave }) {
    const member = storedMember(tx, leave.id)
    if (member === null) return null
    removeMember(tx, member, leave)
    for (const count of holdDelta(countedHold(member.hidden, hold), -1).counts) tx.count(count)
    const hidden = member.hidden === true
    tx.commit(leaveRecord(leave.id, leave.cause, hidden))
    return { hidden }
  },
}

function storedMember(tx: OperationTx, id: string): RoomMemberRecord | null {
  const raw = tx.cell(memberCellKey(id))
  if (raw === undefined) return null
  return memberRecordOf(raw)
}

/** What a leave writes besides the room's holds and its event. */
function removeMember(tx: OperationTx, record: RoomMemberRecord, { id, meta, cause, replaced }: LeaveArgs): void {
  const departure: Departure = { cause }
  if (meta !== undefined) departure.join = joinOf({ ...record, id, meta })
  if (replaced) departure.replaced = replaced
  tx.write({ key: memberCellKey(id), bytes: null })
  tx.writeExpiring({
    key: departingCellKey(id),
    bytes: encodeRoomRecord(departure),
    ttlMs: departingRecordMs(),
  })
  tx.write({ key: leaseMemberCellKey(record.session, id), bytes: null })
  tx.write({ key: memberLeaseCellKey(id), bytes: null })
  if (record.identity !== undefined) {
    tx.write({ key: identityCellKey(record.identity, id), bytes: null })
    if (record.unique) tx.write({ key: uniqueCellKey(record.identity), bytes: null })
  }
  tx.dropPrefix(memberMetaCellPrefix(id))
  tx.dropPrefix(dmReplyCellPrefix(id))
  tx.dropMemberLanes(id)
}

/** A departing record outlives the messages a backend may still keep of the member. */
function departingRecordMs(): number {
  return Math.max(ROOM_DEPARTING_RECORD_MS, 2 * getBroadcastConfig().reconnectTimeout)
}

/** The leave event LEAVE commits for member `id`. */
function leaveRecord(id: string, cause: WireLeaveCause, hidden: boolean): Uint8Array {
  const leave: Extract<RoomCtrlEnvelope, { __r: 'leave' }> = { __r: 'leave', id, ...cause }
  if (hidden) leave.hidden = true
  return encodeRoomRecord(leave)
}

/** The leave events `members`' removal commits, as their size goes. A leave
 *  event's length depends only on its cause and on `hidden`, as member ids have
 *  one length: one record per visibility. */
function leaveCommits(members: readonly MemberSnapshot[], cause: LeaveCause): SizedCommit[] {
  const wire = leaveCauseToWire(cause)
  const commits: SizedCommit[] = []
  for (const hidden of [false, true]) {
    const member = members.find((each) => (each.hidden === true) === hidden)
    if (member !== undefined)
      commits.push({
        lane: OPERATION_COMMIT_LANE,
        payload: leaveRecord(member.id, wire, hidden),
        kept: 'stored',
      })
  }
  return commits
}

const cellTextEncoder = new TextEncoder()

/** A member to remove: its meta is what its departing record keeps of it. */
type Removed = Pick<LeaveArgs, 'id' | 'meta'>

/** Joins a member under the lease in place of `replaced`, once its inbox delivers
 *  (`options.inbox`). False for a unique one whose identity is taken. */
async function joinMember(
  store: RoomStore,
  room: RoomIncarnation,
  lease: RoomLease,
  { join, unique, replaced }: Pick<JoinArgs, 'join' | 'unique'> & { replaced: readonly Removed[] },
  options: JoinOperationOptions,
): Promise<boolean> {
  const { id, inc, hold } = room
  const maxBytes = ROOM_DEPARTING_RECORD_MAX_BYTES / replaced.length
  const replaces = replaced.map((member) => leaveOf(member, replacedCause(), { maxBytes, replaced: true }))
  const joined = await runHosted(lease, async (state) => {
    const args = { lease: state, hold, join, unique, replaces }
    return await settledOperation(id, await store.runJoin(id, inc, JOIN, args, options))
  })
  if (joined.value === 'identity-taken') return false
  const { holds } = joined.value
  afterHoldChange(room, joinHold({ hold, hidden: join.hidden, holds }).after(joined.counters))
  return true
}

/** The leave of a member, with its meta unless its departing record would be over `maxBytes`,
 *  too large for a store, so a member can leave whatever its meta is. */
function leaveOf(
  { id, meta }: Removed,
  leaveCause: LeaveCause,
  { maxBytes, replaced }: { maxBytes: number; replaced?: true },
): LeaveArgs {
  const cause = leaveCauseToWire(leaveCause)
  const leave: LeaveArgs = { id, cause }
  if (replaced) leave.replaced = replaced
  if (encodeRoomRecord({ cause, meta }).byteLength <= maxBytes) leave.meta = meta
  return leave
}

/** Removes a member with its leave, if it is still there. */
async function evictMember(store: RoomStore, room: RoomIncarnation, member: Removed, cause: LeaveCause): Promise<void> {
  const { hold } = room
  const leave = leaveOf(member, cause, { maxBytes: ROOM_DEPARTING_RECORD_MAX_BYTES })
  try {
    const left = await runOperation(store, room, LEAVE, { ...leave, hold })
    if (left.value === null) return
    const delta = holdDelta(countedHold(left.value.hidden, hold), -1)
    afterHoldChange(room, delta.after(left.counters))
  } catch (error) {
    // A room that closed under the eviction ended the member with everyone else.
    if (isOpenIncarnation(await store.reads.readHead(room.id), room.inc)) throw error
  }
}

/** What a join counts: the holds it changed, and itself unless it is hidden. */
function joinHold({ hold, hidden, holds }: Pick<JoinArgs, 'hold'> & { hidden?: boolean; holds: number }): HoldDelta {
  if (hidden && holds === 0) return holdDelta(null, 0)
  return holdDelta(hold, holds, { joining: !hidden })
}

/** The hold a member's leave counts: none for a hidden member. */
function countedHold(hidden: boolean | undefined, hold: HoldConfig | null): HoldConfig | null {
  if (hidden) return null
  return hold
}
