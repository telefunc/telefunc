export { JOIN, LEAVE, joinMember, evictMember, leaveCommits }

import type { JoinOperationOptions, RoomOperation } from '../../backend/contract.js'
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
import type { LeaveCause, ParticipantMeta } from '../../types.js'
import { getBroadcastConfig } from 'telefunc/__internal'
import { assert } from '../../utils/assert.js'
import { memberMetaMutations } from './meta.js'
import { runOperation, settledOperation } from './operations.js'
import { encodeRoomRecord, memberRecordOf } from '../lanes/lanes.js'
import { afterHoldChange, holdDelta } from '../lifecycle/hold.js'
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
  /** Joins only while no other unique join's member has its identity. */
  unique: boolean
}

/** A join: the member's record under the lease, its mark, its meta's keys and identity
 *  marker, and its join event; a non-hidden member holds the room. `'lease-lost'` once
 *  the lease's cell was claimed or removed; `'identity-taken'` where another unique
 *  join's member has the identity. */
const JOIN: RoomOperation<'join', JoinArgs, 'joined' | 'lease-lost' | 'identity-taken'> = {
  name: 'join',
  plan(tx, { lease, hold, join, unique }) {
    const leaseWrites = leaseHosting(lease, tx)
    if (leaseWrites === null) return 'lease-lost'
    for (const mutation of leaseWrites) tx.write(mutation)
    const { id, joinedAt, identity, hidden } = join
    const record: RoomMemberRecord = { joinedAt, metaSeq: 0, metaGen: 0, session: lease.id }
    if (unique) {
      assert(identity !== undefined)
      const key = uniqueCellKey(identity)
      if (tx.cell(key) !== undefined) return 'identity-taken'
      tx.write({ key, bytes: new Uint8Array() })
      record.unique = true
    }
    if (identity !== undefined) record.identity = identity
    if (hidden) record.hidden = true
    tx.write({ key: memberCellKey(id), bytes: encodeRoomRecord(record) })
    tx.write({ key: leaseMemberCellKey(lease.id, id), bytes: new Uint8Array() })
    tx.write({ key: memberLeaseCellKey(id), bytes: cellTextEncoder.encode(lease.id) })
    for (const mutation of memberMetaMutations(id, join.meta)) tx.write(mutation)
    if (identity !== undefined) {
      tx.write({ key: identityCellKey(identity, id), bytes: new Uint8Array() })
    }
    for (const count of holdDelta(countedHold(hidden, hold), 1, { joining: true }).counts) {
      tx.count(count)
    }
    tx.commit(encodeRoomRecord(join))
    return 'joined'
  },
}

/** `meta`: the member's, where who removes it knows it and it isn't too large. */
type LeaveArgs = { id: string; meta?: ParticipantMeta; cause: WireLeaveCause }

/** A leave: the member's record, identity marker, lease mark, meta, DM replies,
 *  lanes and the frames it retained go, with its leave event, and its departing
 *  record is written. Null once the member was gone; else whether it was
 *  hidden, as a hidden one held nothing. */
const LEAVE: RoomOperation<'leave', LeaveArgs & { hold: HoldConfig | null }, { hidden: boolean } | null> = {
  name: 'leave',
  plan(tx, { id, meta, cause, hold }) {
    const memberKey = memberCellKey(id)
    const raw = tx.cell(memberKey)
    if (raw === undefined) return null
    const record = memberRecordOf(raw)
    const departure: Departure = { cause }
    if (meta !== undefined) departure.join = joinOf({ ...record, id, meta })
    tx.write({ key: memberKey, bytes: null })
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
    for (const count of holdDelta(countedHold(record.hidden, hold), -1).counts) tx.count(count)
    tx.dropPrefix(memberMetaCellPrefix(id))
    tx.dropPrefix(dmReplyCellPrefix(id))
    tx.dropMemberLanes(id)
    tx.commit(leaveRecord(id, cause, record.hidden === true))
    return { hidden: record.hidden === true }
  },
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

/** Joins a member under the lease, once its inbox delivers (`options.inbox`). False for a
 *  unique one whose identity is taken. */
async function joinMember(
  store: RoomStore,
  room: RoomIncarnation,
  lease: RoomLease,
  { join, unique }: Pick<JoinArgs, 'join' | 'unique'>,
  options: JoinOperationOptions,
): Promise<boolean> {
  const { id, inc, hold } = room
  const joined = await runHosted(lease, async (state) => {
    const args = { lease: state, hold, join, unique }
    return await settledOperation(id, await store.runJoin(id, inc, JOIN, args, options))
  })
  if (joined.value === 'identity-taken') return false
  const delta = holdDelta(countedHold(join.hidden, hold), 1, { joining: true })
  afterHoldChange(room, delta.after(joined.counters))
  return true
}

/** The meta a departing record keeps: none where the record would be too large for a store,
 *  so a member can leave whatever its meta is. */
function departingMeta(meta: ParticipantMeta | undefined, cause: WireLeaveCause): ParticipantMeta | undefined {
  const { byteLength } = encodeRoomRecord({ cause, meta })
  if (byteLength > ROOM_DEPARTING_RECORD_MAX_BYTES) return undefined
  return meta
}

/** Removes a member with its leave, if it is still there. */
async function evictMember(
  store: RoomStore,
  room: RoomIncarnation,
  { id, meta }: Pick<LeaveArgs, 'id' | 'meta'>,
  cause: LeaveCause,
): Promise<void> {
  const wire = leaveCauseToWire(cause)
  try {
    const left = await runOperation(store, room, LEAVE, {
      id,
      meta: departingMeta(meta, wire),
      cause: wire,
      hold: room.hold,
    })
    if (left.value === null) return
    const delta = holdDelta(countedHold(left.value.hidden, room.hold), -1)
    afterHoldChange(room, delta.after(left.counters))
  } catch (error) {
    // A room that closed under the eviction ended the member with everyone else.
    if (isOpenIncarnation(await store.reads.readHead(room.id), room.inc)) throw error
  }
}

/** The hold a member's join and leave count: none for a hidden member. */
function countedHold(hidden: boolean | undefined, hold: HoldConfig | null): HoldConfig | null {
  if (hidden) return null
  return hold
}
