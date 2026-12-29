export {
  reapAndReadRoster,
  readDepartures,
  reapAndReadMembersById,
  readMembersById,
  reapAndCountRoster,
  reapAndResolveIdentity,
}

import { assert } from '../../utils/assert.js'
import type { MemberSnapshot } from '../../shared/protocol.js'
import type { RosterRead } from '../../shared/RoomModel.js'
import type { RoomMemberRecord, RoomIncarnation } from '../common/protocol.js'
import type { LeaveCause } from '../../shared/leaveCause.js'
import type { ParticipantMeta } from '../../types.js'
import { memberMetaOf, readMembersMetaCells, type MemberMetaCells } from './meta.js'
import { readOpenCells, readPrefix, readPrefixAt, type Kept } from './cellStore.js'
import { eachInFlight } from './inFlight.js'
import type { CellsRead } from '../../backend/contract.js'
import type { RoomStore } from '../../backend/RoomStore.js'
import { roomClosedError } from '../../shared/errors.js'
import { joinedMember, leaveCauseFromWire } from '../../shared/protocol.js'
import { departureOf, memberRecordOf, type CommitFitsBeforeWriting } from '../lanes/lanes.js'
import {
  LEASE_CELL_PREFIX,
  MEMBER_CELL_PREFIX,
  MEMBER_LEASE_BESIDE,
  departingCellKey,
  identityCellPrefix,
  memberCellKey,
  memberIdOfCellKey,
} from './cells.js'
import { reapLeases } from './lease.js'

// The room's members as read from its cells, each read after reaping the lapsed
// leases it found. A member counts only while it hosts: the cell of the lease it
// joined under, read beside its record in the same turn, is there.

/** The members that host, and the ids of those a read left out as their lease ended. */
type Roster = { members: MemberSnapshot[]; leaving: ReadonlySet<string> }

/** Whether the member whose record is `key` in `read` hosts: the read gives its lease
 *  beside it until that ended. A member is written and removed with its lease's reference,
 *  so a record read without one is a bug. */
function hosts(read: Extract<CellsRead, { kind: 'read' }>, key: string): boolean {
  const lease = read.beside?.get(key)
  if (lease === undefined) {
    assert(false, `the member record ${key} was read without its lease reference`)
  }
  return lease !== null
}

/** The members that host, and the room's host, which stays while nobody runs it. */
function present({ inc }: RoomIncarnation): Kept {
  const host = memberCellKey(inc)
  return { beside: MEMBER_LEASE_BESIDE, keeps: (read, key) => key === host || hosts(read, key) }
}

/** The members that host, as `reapAndRead()` reads them. */
async function reapAndReadRoster(store: RoomStore, room: RoomIncarnation): Promise<Roster> {
  return await reapAndRead(store, room, () => readRoster(store, room))
}

/** What `read` reads, or reads again once a lapsed lease was ended. */
async function reapAndRead<T>(store: RoomStore, room: RoomIncarnation, read: () => Promise<T>): Promise<T> {
  const [{ lapsed }, value] = await Promise.all([readPrefixAt(store, room, LEASE_CELL_PREFIX), read()])
  if (!(await reapLeases(store, room, lapsed))) return value
  return await read()
}

async function readRoster(store: RoomStore, room: RoomIncarnation): Promise<Roster> {
  const { cells, left } = await readPrefixAt(store, room, MEMBER_CELL_PREFIX, present(room))
  // After the member read: each member's cells are as new as its record or newer, so the
  // updates after the record's seq bring a view to them.
  const metaCells = await readMembersMetaCells(store, room, cells)
  return {
    members: await liveMembers(memberRecords(cells), metaCells),
    leaving: new Set(left.map(memberIdOfCellKey)),
  }
}

/** Why each of `ids` left and whether another's join replaced it (`departing`), and who they
 *  were (`departed`), for those whose departing record the backend hasn't expired yet. Read
 *  after the members, a leave committing in between has its record. */
async function readDepartures(
  store: RoomStore,
  room: RoomIncarnation,
  ids: readonly string[],
): Promise<Required<Pick<RosterRead, 'departing' | 'departed'>>> {
  const departing = new Map<string, { cause: LeaveCause; replaced: boolean }>()
  const departed: MemberSnapshot[] = []
  if (ids.length === 0) return { departing, departed }
  const read = await store.reads.readExpiringCells(room.id, room.inc, ids.map(departingCellKey))
  if (read.kind === 'stale-incarnation') throw roomClosedError(room.id)
  for (const id of ids) {
    const raw = read.cells.get(departingCellKey(id))
    if (raw === undefined) continue
    const { cause, replaced, join } = departureOf(raw)
    departing.set(id, { cause: leaveCauseFromWire(cause), replaced: replaced === true })
    if (join !== undefined) departed.push(joinedMember(join))
  }
  return { departing, departed }
}

function* memberRecords(cells: ReadonlyMap<string, Uint8Array>): Generator<readonly [string, Uint8Array]> {
  for (const [key, raw] of cells) yield [memberIdOfCellKey(key), raw]
}

/** Those of `ids` that host, as `reapAndRead()` reads them. `checkBeforeWriting` runs on
 *  each read's members before what follows it: on the first read's before the reap, the
 *  lookup's first write, so a call its own commit would refuse writes nothing; on the
 *  reread's before the call's own commits to them. */
async function reapAndReadMembersById(
  store: RoomStore,
  room: RoomIncarnation,
  ids: string[],
  checkBeforeWriting?: CommitFitsBeforeWriting,
): Promise<MemberSnapshot[]> {
  return await reapAndRead(store, room, async () => {
    const members = await readMembersById(store, room, ids)
    checkBeforeWriting?.(members)
    return members
  })
}

async function readMembersById(store: RoomStore, room: RoomIncarnation, ids: string[]): Promise<MemberSnapshot[]> {
  const { beside, keeps } = present(room)
  const read = await readOpenCells(store, room, ids.map(memberCellKey), beside)
  const { cells } = read
  const metaCells = new Map<string, MemberMetaCells>()
  const entries = ids.flatMap((id) => {
    const key = memberCellKey(id)
    const raw = cells.get(key)
    if (raw === undefined || !keeps(read, key)) return []
    return [[id, raw] as const]
  })
  await eachInFlight(entries, async ([id]) => {
    metaCells.set(id, (await readMembersMetaCells(store, room, cells, id)).get(id) ?? [])
  })
  return await liveMembers(entries, metaCells)
}

/** In the order of `entries`. */
async function liveMembers(
  entries: Iterable<readonly [string, Uint8Array]>,
  metaCells: ReadonlyMap<string, MemberMetaCells>,
): Promise<MemberSnapshot[]> {
  const members: MemberSnapshot[] = []
  await eachInFlight(numbered(entries), async ([i, [id, raw]]) => {
    const record = memberRecordOf(raw)
    const cells = metaCells.get(id)
    let meta: ParticipantMeta
    if (cells !== undefined) meta = await memberMetaOf(id, record.metaGen, cells)
    else meta = {}
    members[i] = memberSnapshot(id, record, meta)
  })
  return members
}

function* numbered<T>(items: Iterable<T>): Generator<readonly [number, T]> {
  let i = 0
  for (const item of items) yield [i++, item]
}

function memberSnapshot(id: string, record: RoomMemberRecord, meta: ParticipantMeta): MemberSnapshot {
  const snapshot: MemberSnapshot = {
    id,
    meta,
    joinedAt: record.joinedAt,
    metaSeq: record.metaSeq,
    identity: record.identity ?? null,
  }
  if (record.hidden) snapshot.hidden = true
  if (record.disconnected) snapshot.disconnected = true
  return snapshot
}

/** How many members host and aren't hidden, as `reapAndRead()` reads them. */
async function reapAndCountRoster(store: RoomStore, room: RoomIncarnation): Promise<number> {
  return await reapAndRead(store, room, () => countRoster(store, room))
}

/** The members that host and aren't hidden, from their records alone: a count reads no meta. */
async function countRoster(store: RoomStore, room: RoomIncarnation): Promise<number> {
  const { cells } = await readPrefixAt(store, room, MEMBER_CELL_PREFIX, present(room))
  let count = 0
  for (const raw of cells.values()) {
    // slopzero-ignore utf8-chunk-boundary-corruption: each cell holds one whole record
    if (!memberRecordOf(raw).hidden) count++
  }
  return count
}

/** Its tabs, as `reapAndReadMembersById` reads them, with
 *  `checkBeforeWriting` run as it runs it. */
async function reapAndResolveIdentity(
  store: RoomStore,
  room: RoomIncarnation,
  identity: string,
  checkBeforeWriting?: CommitFitsBeforeWriting,
): Promise<MemberSnapshot[]> {
  const prefix = identityCellPrefix(identity)
  const markers = await readPrefix(store, room, prefix)
  const ids = Array.from(markers.keys(), (key) => key.slice(prefix.length))
  const members = await reapAndReadMembersById(store, room, ids, checkBeforeWriting)
  // A member and its identity marker are written and removed in one compare-exchange.
  assert(members.every((member) => member.identity === identity))
  return members
}
