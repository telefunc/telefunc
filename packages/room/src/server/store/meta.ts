export {
  metaAfter,
  readRoomMeta,
  readRoomMetaSeq,
  roomMetaSeqOf,
  writeRoomMeta,
  dropReplacedMetaGenerations,
  memberMetaMutations,
  SET_ROOM_META,
  SET_MEMBER_META,
  SET_MEMBER_CONNECTION,
  setMemberMeta,
  setMemberConnection,
  readMembersMetaCells,
  memberMetaOf,
}
export type { StoredRoomMeta, RoomMetaWrite, MemberMetaWrite, MemberMetaCells }

import { hasKey } from '../../shared/hasKey.js'
import type { RoomStore } from '../../backend/RoomStore.js'
import { checkMessage, getOrCreate, type ValueShield } from 'telefunc/__internal'
import { CELL_PAGE_SIZE, type CellMutation, type OperationTx, type RoomOperation } from '../../backend/contract.js'
import { assert } from '../../utils/assert.js'
import { decodeCellCounter } from '../../backend/semantics.js'
import { Slice } from '../../shared/Slice.js'
import { participantGoneError, roomClosedError } from '../../shared/errors.js'
import { compareMetaEntries, metaEntriesAt, metaObject } from '../../shared/RoomMetaState.js'
import { mergeAttributes } from '../../shared/MemberMeta.js'
import { freezeMeta } from '../../shared/freezeMeta.js'
import type { MemberMetaUpdate, RoomCtrlEnvelope, RoomMetaEntry, RoomMetaUpdate } from '../../shared/protocol.js'
import type { RoomConfigRecord, RoomMemberRecord, RoomIncarnation, RoomIncarnationId } from '../common/protocol.js'
import type { ParticipantMeta, RoomMeta } from '../../types.js'
import {
  holdsClaims,
  MEMBER_META_CELL_PREFIX,
  META_CELL_PREFIX,
  META_DROP_CELL_PREFIX,
  META_DROP_PENDING_CELL_KEY,
  META_GEN_CELL_KEY,
  META_SEQ_CELL_KEY,
  memberCellKey,
  memberIdOfMetaCellKey,
  memberMetaCellPrefix,
  memberMetaGenPrefix,
  memberMetaGenOfCellKey,
  metaDropCellKey,
  metaKeyCellKey,
  metaKeyOfCellKey,
  roomMetaGenPrefix,
} from './cells.js'
import { deleteCells, readOpenCells } from './cellStore.js'
import { eachInFlight } from './inFlight.js'
import { EXCHANGE_CONFLICT, retryCompareExchange } from './retryCompareExchange.js'
import { runOperation } from './operations.js'
import { decodeRoomRecord, encodeRoomRecord, memberRecordOf } from '../lanes/lanes.js'
import { fieldsOf, numberOf } from '../../shared/readers.js'

// A meta, the room's or a member's, is a cell per top-level key under its generation's
// prefix, each holding the key's value and place. A replace writes a new generation; a
// merge writes its keys into the current one.

/** `entries` in key order; `seq` counts the writes that made them, so it orders `update` events. */
type StoredRoomMeta = { entries: RoomMetaEntry[]; seq: number }
/** The whole meta, or the keys to merge into it, where an `undefined` value deletes the key. */
type MetaWrite<Meta> = { replace: Meta } | { merge: Meta }
type RoomMetaWrite = MetaWrite<RoomMeta>
type MemberMetaWrite = MetaWrite<ParticipantMeta>

/** A member's meta cells as read, by cell key. */
type MemberMetaCells = Array<readonly [string, Uint8Array]>
/** A key's place: the seq the write that added it was placed at, which every
 *  later write's is higher than, and its index in that write. Keys that
 *  concurrent writes added tie, and go by key. */
type MetaKeyCell = { value: unknown; place: [seq: number, index: number, ...unknown[]] }

function metaWriteOf<Meta>(write: MetaWrite<Meta>): { kind: 'replace' | 'merge'; attrs: Meta } {
  if (hasKey(write, 'replace')) return { kind: 'replace', attrs: write.replace }
  return { kind: 'merge', attrs: write.merge }
}

/** The member's meta once `write` is saved over `meta`. */
function metaAfter(meta: ParticipantMeta, write: MemberMetaWrite): ParticipantMeta {
  if (hasKey(write, 'replace')) return freezeMeta(write.replace)
  return mergeAttributes(meta, write.merge)
}

/** Paged reads that a write landing in invalidates before the read takes the meta in one call. */
const META_PAGED_READS = 2

function metaKeyMutation(prefix: string, [key, value, placeSeq, placeIndex]: RoomMetaEntry): CellMutation {
  const cell: MetaKeyCell = { value, place: [placeSeq, placeIndex] }
  return { key: metaKeyCellKey(prefix, key), bytes: encodeRoomRecord(cell) }
}

/** A merge's keys: a cell keeps its place, a new one is placed at `seq` by its index,
 *  and an `undefined` value removes its key, as in `mergeAttributes`. */
function mergeMeta(tx: OperationTx, attrs: RoomMeta, prefix: string, seq: number): (RoomMetaEntry | [key: string])[] {
  return Object.entries(attrs).map(([key, value], index) => {
    const cellKey = metaKeyCellKey(prefix, key)
    const found = tx.cell(cellKey)
    if (value === undefined) {
      tx.write({ key: cellKey, bytes: null })
      return [key]
    }
    let cell: MetaKeyCell
    if (found === undefined) cell = { value, place: [seq, index] }
    else cell = { ...metaKeyCellOf(found), value }
    tx.write({ key: cellKey, bytes: encodeRoomRecord(cell) })
    return [key, value, cell.place[0], cell.place[1]]
  })
}

/** A meta key's cell as `metaKeyMutation()` writes it. */
function metaKeyCellOf(bytes: Uint8Array): MetaKeyCell {
  const cell = fieldsOf(decodeRoomRecord(bytes), 'A meta key cell')
  const { place } = cell
  assert(Array.isArray(place) && place.length >= 2, "A meta key cell's place needs two numbers")
  return {
    ...cell,
    value: cell.value,
    place: [numberOf(place[0], 'A meta place'), numberOf(place[1], 'A meta place'), ...place.slice(2)],
  }
}

/** A meta generation, as `genMutation()` and a drop mark write it. */
function metaGenOf(bytes: Uint8Array): number {
  return numberOf(decodeRoomRecord(bytes), 'A meta generation')
}

/** The keys of `cells` in the generation at `prefix`, sorted; another
 *  generation's cells are skipped. */
function metaRun(cells: Iterable<readonly [string, Uint8Array]>, prefix: string): RoomMetaEntry[] {
  const run: RoomMetaEntry[] = []
  for (const [cellKey, raw] of cells) {
    const key = metaKeyOfCellKey(prefix, cellKey)
    if (key === null) continue
    const { value, place } = metaKeyCellOf(raw)
    run.push([key, value, place[0], place[1]])
  }
  return run.sort(compareMetaEntries)
}

/** The sorted runs as one, merged two at a time, a `ROOM_PLAN_SLICE_MS` slice per turn. */
async function mergeRuns(runs: RoomMetaEntry[][]): Promise<RoomMetaEntry[]> {
  const slice = new Slice()
  while (runs.length > 1) {
    const merged: RoomMetaEntry[][] = []
    // Each run waits for the one after it; the last of an odd count goes on alone.
    let waiting: RoomMetaEntry[] | null = null
    for (const run of runs) {
      if (waiting === null) waiting = run
      else {
        merged.push(await mergePair(waiting, run, slice))
        waiting = null
      }
    }
    if (waiting !== null) merged.push(waiting)
    runs = merged
  }
  return runs[0] ?? []
}

/** Two sorted runs as one, within `slice`. */
async function mergePair(a: RoomMetaEntry[], b: RoomMetaEntry[], slice: Slice): Promise<RoomMetaEntry[]> {
  const out: RoomMetaEntry[] = []
  // Past a run's end, its next entry is undefined.
  let i = 0
  let j = 0
  let x = a[i]
  let y = b[j]
  while (x !== undefined && y !== undefined) {
    if (compareMetaEntries(x, y) < 0) {
      out.push(x)
      x = a[++i]
    } else {
      out.push(y)
      y = b[++j]
    }
    if (out.length % CELL_PAGE_SIZE === 0 && slice.over) await slice.next()
  }
  for (; x !== undefined; x = a[++i]) out.push(x)
  for (; y !== undefined; y = b[++j]) out.push(y)
  return out
}

/** Null once the incarnation is gone. Until its first write, the meta is the one the room
 *  was created with. A read pages its generation's keys between two reads of `meta:seq`,
 *  which every write counts, and keeps the pages only when no write landed between. */
async function readRoomMeta(
  store: RoomStore,
  roomId: string,
  config: RoomConfigRecord,
): Promise<StoredRoomMeta | null> {
  for (let attempt = 0; attempt < META_PAGED_READS; attempt++) {
    const read = await readMetaPaged(store, roomId, config)
    if (read !== 'raced') return read
  }
  return await readMetaWhole(store, roomId, config.inc)
}

/** The meta paged between two reads of `meta:seq`; `'raced'` when a write landed between. */
async function readMetaPaged(
  store: RoomStore,
  roomId: string,
  { inc, meta }: RoomConfigRecord,
): Promise<StoredRoomMeta | null | 'raced'> {
  const { reads } = store
  const before = await reads.readCells(roomId, inc, { keys: [META_SEQ_CELL_KEY, META_GEN_CELL_KEY] })
  if (before.kind === 'stale-incarnation') return null
  const seq = before.cells.get(META_SEQ_CELL_KEY)
  if (seq === undefined) return { entries: metaEntriesAt(meta, 0), seq: 0 }
  // The first write stores the generation with `meta:seq`.
  const gen = before.cells.get(META_GEN_CELL_KEY)
  assert(gen !== undefined)
  const prefix = roomMetaGenPrefix(metaGenOf(gen))
  const runs: RoomMetaEntry[][] = []
  const slice = new Slice()
  for await (const page of reads.readCellPages(roomId, inc, prefix)) {
    if (page.kind === 'stale-incarnation') return null
    runs.push(metaRun(page.cells, prefix))
    if (slice.over) await slice.next()
  }
  const after = await reads.readCells(roomId, inc, { keys: [META_SEQ_CELL_KEY] })
  if (after.kind === 'stale-incarnation') return null
  if (after.versions.get(META_SEQ_CELL_KEY) !== before.versions.get(META_SEQ_CELL_KEY)) {
    return 'raced'
  }
  return { entries: await mergeRuns(runs), seq: decodeCellCounter(seq).value }
}

/** The whole meta in one read, cut into runs of `CELL_PAGE_SIZE` as pages would be. */
async function readMetaWhole(store: RoomStore, roomId: string, inc: string): Promise<StoredRoomMeta | null> {
  const read = await store.reads.readCells(roomId, inc, { prefix: META_CELL_PREFIX })
  if (read.kind === 'stale-incarnation') return null
  const gen = read.cells.get(META_GEN_CELL_KEY)
  const seq = read.cells.get(META_SEQ_CELL_KEY)
  assert(gen !== undefined && seq !== undefined)
  const prefix = roomMetaGenPrefix(metaGenOf(gen))
  const runs: RoomMetaEntry[][] = []
  let run = new Map<string, Uint8Array>()
  const slice = new Slice()
  for (const [key, raw] of read.cells) {
    if (key.startsWith(prefix)) run.set(key, raw)
    if (run.size < CELL_PAGE_SIZE) continue
    runs.push(metaRun(run, prefix))
    run = new Map()
    if (slice.over) await slice.next()
  }
  runs.push(metaRun(run, prefix))
  return { entries: await mergeRuns(runs), seq: decodeCellCounter(seq).value }
}

/** How many writes the stored meta reflects; null once the incarnation is gone. */
async function readRoomMetaSeq(store: RoomStore, roomId: string, inc: string): Promise<number | null> {
  const read = await store.reads.readCells(roomId, inc, { keys: [META_SEQ_CELL_KEY] })
  if (read.kind === 'stale-incarnation') return null
  return roomMetaSeqOf(read.cells)
}

/** How many writes the stored meta reflects, by its counter among `cells`. */
function roomMetaSeqOf(cells: ReadonlyMap<string, Uint8Array>): number {
  const seq = cells.get(META_SEQ_CELL_KEY)
  if (seq === undefined) return 0
  return decodeCellCounter(seq).value
}

type SetRoomMetaArgs = { write: RoomMetaWrite; created: RoomMeta; checkedAt?: number }
type SetRoomMetaResult = { drop: boolean; conflict?: boolean }

/** The room's meta write and its `update` event, at the next `meta:seq`, which every
 *  write counts; views apply the events in seq order. Every write reads `meta:seq`, so of
 *  two racing writes one replans on the meta the other left.
 *  - First write (no `meta:seq` yet): stores the whole meta as generation 0, the replace,
 *    or the merge applied to `created`, the meta the room was created with.
 *  - Merge: writes only its keys, in the current generation. A key already there keeps
 *    its place; a new one is placed at the `meta:seq` the merge read.
 *  - Replace: writes the whole meta as a new generation, marks the old one
 *    to drop and flags a drop pending.
 *  Returns whether the write leaves a drop: a replace's own, or a pending
 *  one a merge read. */
const SET_ROOM_META: RoomOperation<'setRoomMeta', SetRoomMetaArgs, SetRoomMetaResult> = {
  name: 'setRoomMeta',
  plan(tx, { write, created, checkedAt }) {
    const { kind, attrs } = metaWriteOf(write)
    const raw = tx.cell(META_SEQ_CELL_KEY)
    let count = 0
    if (raw !== undefined) count = decodeCellCounter(raw).value
    // Read with `meta:seq`, which a first write writes with it, and the
    // flag a replace writes with it.
    const rawGen = tx.cell(META_GEN_CELL_KEY)
    const dropPending = tx.cell(META_DROP_PENDING_CELL_KEY) !== undefined
    if (checkedAt !== undefined && checkedAt !== count) return { drop: false, conflict: true }
    if (raw === undefined) {
      let firstAttrs = attrs
      if (kind === 'merge') firstAttrs = mergeAttributes(created, attrs)
      const meta = metaEntriesAt(firstAttrs, 0)
      const prefix = roomMetaGenPrefix(0)
      tx.write(genMutation(0))
      for (const entry of meta) tx.write(metaKeyMutation(prefix, entry))
      tx.count({ key: META_SEQ_CELL_KEY, delta: 1, create: true })
      tx.commit(encodeRoomRecord({ __r: 'update', seq: 1, meta } satisfies RoomMetaUpdate))
      return { drop: false }
    }
    assert(rawGen !== undefined)
    const gen = metaGenOf(rawGen)
    tx.count({ key: META_SEQ_CELL_KEY, delta: 1 })
    if (kind === 'replace') {
      const meta = metaEntriesAt(attrs, count)
      const prefix = roomMetaGenPrefix(count)
      tx.write(genMutation(count))
      tx.write({ key: metaDropCellKey(gen), bytes: encodeRoomRecord(gen) })
      tx.write({ key: META_DROP_PENDING_CELL_KEY, bytes: new Uint8Array() })
      for (const entry of meta) tx.write(metaKeyMutation(prefix, entry))
      tx.commit(encodeRoomRecord({ __r: 'update', seq: count + 1, meta } satisfies RoomMetaUpdate))
      return { drop: true }
    }
    const prefix = roomMetaGenPrefix(gen)
    const changes = mergeMeta(tx, attrs, prefix, count)
    tx.commit(encodeRoomRecord({ __r: 'update', seq: count + 1, changes } satisfies RoomMetaUpdate))
    return { drop: dropPending }
  },
}

/** Writes the room's meta with its event. Returns whether it left a drop
 *  (`SET_ROOM_META`), which `writeMeta()` in roomStatics.ts runs in a call of its own. */
async function writeRoomMeta(
  store: RoomStore,
  roomId: string,
  config: RoomConfigRecord,
  write: RoomMetaWrite,
  types?: ValueShield,
): Promise<boolean> {
  const room = { id: roomId, inc: config.inc }
  const created = config.meta
  if (!types) return (await runOperation(store, room, SET_ROOM_META, { write, created })).value.drop
  return retryCompareExchange(async () => {
    let checkedAt
    let proposed
    if (hasKey(write, 'replace')) proposed = write.replace
    else {
      // Check the whole result, including deletions, against the version the store will change.
      const current = await readRoomMeta(store, roomId, config)
      if (!current) throw roomClosedError(roomId)
      checkedAt = current.seq
      proposed = metaAfter(metaObject(current.entries), write)
    }
    const checked = checkMessage('server', types, 'roomMeta', proposed)
    let accepted = write
    if (checked !== proposed) accepted = { replace: checked }
    const { value } = await runOperation(store, room, SET_ROOM_META, { write: accepted, created, checkedAt })
    if (value.conflict) return EXCHANGE_CONFLICT
    return value.drop
  })
}

/** Each generation a replace marked, a page per exchange and a `ROOM_PLAN_SLICE_MS`
 *  slice per turn, its mark going with its last page, and the pending flag with the last
 *  mark's, at the version read with the marks. A marked generation stopped being
 *  `meta:gen` in the exchange that marked it, so whichever meta write finishes a mark
 *  drops no live key. */
async function dropReplacedMetaGenerations(store: RoomStore, room: RoomIncarnationId): Promise<void> {
  // A page read that fails after a page's delete fails the drop as the delete may have.
  const read = await store.reads.readCells(room.id, room.inc, { prefix: META_DROP_CELL_PREFIX })
  if (read.kind === 'stale-incarnation') return
  const slice = new Slice()
  // Each exchange's deletes wait for the next page, so a generation's last page goes with its mark.
  let held: string[] = []
  for (const [mark, raw] of read.cells) {
    if (mark === META_DROP_PENDING_CELL_KEY) continue
    for await (const page of store.reads.readCellPages(room.id, room.inc, roomMetaGenPrefix(metaGenOf(raw)))) {
      if (page.kind === 'stale-incarnation') return
      if (held.length > 0 && !(await deleteCells(store, room, held))) return
      held = [...page.cells.keys()]
      if (slice.over) await slice.next()
    }
    held.push(mark)
  }
  await retirePendingDrop(store, room, held, read.versions.get(META_DROP_PENDING_CELL_KEY))
}

/** The drop's last exchange: `keys`, and the pending flag where it is still at `pending`,
 *  the version read with the marks the drop finished. A replace that marked meanwhile
 *  wrote the flag again: the exchange conflicts, `keys` go alone, and the flag stays for
 *  that replace's drop or the next meta write. */
async function retirePendingDrop(
  store: RoomStore,
  room: RoomIncarnationId,
  keys: string[],
  pending: string | undefined,
): Promise<void> {
  if (pending !== undefined) {
    const result = await store.compareExchangeCells(room.id, room.inc, {
      expect: [{ key: META_DROP_PENDING_CELL_KEY, version: pending }],
      mutations: [...keys, META_DROP_PENDING_CELL_KEY].map((key) => ({ key, bytes: null })),
    })
    if (result.kind !== 'conflict') return
  }
  if (keys.length > 0) await deleteCells(store, room, keys)
}

function genMutation(gen: number): CellMutation {
  return { key: META_GEN_CELL_KEY, bytes: encodeRoomRecord(gen) }
}

/** A joining member's meta: generation 0, its keys placed at seq 0. */
function memberMetaMutations(id: string, meta: ParticipantMeta): CellMutation[] {
  const prefix = memberMetaGenPrefix(id, 0)
  return metaEntriesAt(meta, 0).map((entry) => metaKeyMutation(prefix, entry))
}

type SetMemberMetaArgs = {
  id: string
  write: MemberMetaWrite
  /** The claims the write requires (`RoomWrites.claims`). */
  claims: string[]
}
type MemberMetaWritten = {
  update: MemberMetaUpdate
  event: Extract<RoomCtrlEnvelope, { __r: 'p-meta' }>
}

/** A member's meta write and its event, counted in the record's `metaSeq`; `'gone'` once
 *  the member left. A merge writes its keys, a key already there keeping its place; a
 *  replace writes its keys and its mark into a new generation, which the old one's cells
 *  leave with. New keys are placed at the write's own `metaSeq`. */
const SET_MEMBER_META: RoomOperation<'setMemberMeta', SetMemberMetaArgs, MemberMetaWritten | 'gone'> = {
  name: 'setMemberMeta',
  plan(tx, { id, write, claims }) {
    const { kind, attrs } = metaWriteOf(write)
    const memberKey = memberCellKey(id)
    const raw = tx.cell(memberKey)
    if (raw === undefined || !holdsClaims(tx, claims)) return 'gone'
    const record = memberRecordOf(raw)
    const seq = record.metaSeq + 1
    let gen = record.metaGen
    if (kind === 'replace') gen = seq
    const prefix = memberMetaGenPrefix(id, gen)
    let update: MemberMetaUpdate
    if (kind === 'replace') {
      tx.dropPrefix(memberMetaGenPrefix(id, record.metaGen))
      for (const entry of metaEntriesAt(attrs, seq)) tx.write(metaKeyMutation(prefix, entry))
      tx.write({ key: prefix, bytes: new Uint8Array() })
      update = { seq, meta: attrs }
      if (record.disconnected) update.disconnected = true
    } else {
      mergeMeta(tx, attrs, prefix, seq)
      update = { seq, attrs }
    }
    tx.write({
      key: memberKey,
      bytes: encodeRoomRecord({ ...record, metaSeq: seq, metaGen: gen } satisfies RoomMemberRecord),
    })
    const event: MemberMetaWritten['event'] = { __r: 'p-meta', id, ...update }
    if (record.hidden) event.hidden = true
    tx.commit(encodeRoomRecord(event))
    return { update, event }
  },
}

/** Writes member `id`'s meta with its event. */
async function setMemberMeta(
  store: RoomStore,
  room: RoomIncarnation,
  args: SetMemberMetaArgs,
): Promise<MemberMetaWritten> {
  const { value } = await runOperation(store, room, SET_MEMBER_META, args)
  if (value === 'gone') throw participantGoneError(args.id)
  return value
}

type SetMemberConnectionArgs = { id: string; connected: boolean }

/** The connection of the page holding member `id`, at the next `metaSeq`, and its event;
 *  null when the record already has it, `'gone'` once the member left. */
const SET_MEMBER_CONNECTION: RoomOperation<
  'setMemberConnection',
  SetMemberConnectionArgs,
  MemberMetaWritten['event'] | null | 'gone'
> = {
  name: 'setMemberConnection',
  plan(tx, { id, connected }) {
    const memberKey = memberCellKey(id)
    const raw = tx.cell(memberKey)
    if (raw === undefined) return 'gone'
    const { disconnected, ...record } = memberRecordOf(raw)
    if (connected === (disconnected !== true)) return null
    const seq = record.metaSeq + 1
    const next: RoomMemberRecord = { ...record, metaSeq: seq }
    if (!connected) next.disconnected = true
    tx.write({ key: memberKey, bytes: encodeRoomRecord(next) })
    const event: MemberMetaWritten['event'] = { __r: 'p-meta', id, seq, connected }
    if (record.hidden) event.hidden = true
    tx.commit(encodeRoomRecord(event))
    return event
  },
}

/** Writes the connection of member `id`'s page with its event, which it returns; null when
 *  the record already has it. */
async function setMemberConnection(
  store: RoomStore,
  room: RoomIncarnation,
  id: string,
  connected: boolean,
): Promise<MemberMetaWritten['event'] | null> {
  const { value } = await runOperation(store, room, SET_MEMBER_CONNECTION, { id, connected })
  if (value === 'gone') throw participantGoneError(id)
  return value
}

/** The meta cells of every member, or of member `id`, by member, read after their
 *  `records` (by cell key). A page is one read that holds a member's cells together, so a
 *  member's cells within a page are as one write left them; the member a page boundary
 *  cuts is settled by `settleMemberMetaCells`. */
async function readMembersMetaCells(
  store: RoomStore,
  room: RoomIncarnationId,
  records: ReadonlyMap<string, Uint8Array>,
  id?: string,
): Promise<Map<string, MemberMetaCells>> {
  let prefix = MEMBER_META_CELL_PREFIX
  if (id !== undefined) prefix = memberMetaCellPrefix(id)
  const { byMember, cut } = await readMetaCellPages(store, room, prefix)
  await eachInFlight(cut, async (id) => {
    const seq = metaSeqOf(records.get(memberCellKey(id)))
    const cells = byMember.get(id)
    assert(cells !== undefined)
    // slopzero-ignore stale-async-state-overwrite: a member is cut once, so only its settle writes it
    byMember.set(id, await settleMemberMetaCells(store, room, { id, seq, cells }))
  })
  return byMember
}

/** The meta cells under `prefix` by member, a page and a `ROOM_PLAN_SLICE_MS` slice at a
 *  time, and the members that held a page's last cell with a page after it. */
async function readMetaCellPages(
  store: RoomStore,
  room: RoomIncarnationId,
  prefix: string,
): Promise<{ byMember: Map<string, MemberMetaCells>; cut: Set<string> }> {
  const byMember = new Map<string, MemberMetaCells>()
  const cut = new Set<string>()
  let last: string | undefined
  const slice = new Slice()
  for await (const page of store.reads.readCellPages(room.id, room.inc, prefix)) {
    if (page.kind === 'stale-incarnation') throw roomClosedError(room.id)
    if (last !== undefined) cut.add(last)
    for (const cell of page.cells) {
      last = memberIdOfMetaCellKey(cell[0])
      getOrCreate(byMember, last, () => []).push(cell)
    }
    if (slice.over) await slice.next()
  }
  return { byMember, cut }
}

/** Member `id`'s `cells`, which a page boundary cut, read after its record was at `seq`. */
type CutMember = { id: string; seq: number | undefined; cells: MemberMetaCells }

/** A cut member's cells: kept while its record is still at the `seq` they were
 *  read after, as every meta write moves it, else read again, up to
 *  `META_PAGED_READS` times, then in one call. */
async function settleMemberMetaCells(
  store: RoomStore,
  room: RoomIncarnationId,
  member: CutMember,
): Promise<MemberMetaCells> {
  const { id } = member
  let { seq, cells } = member
  const memberKey = memberCellKey(id)
  for (let reads = 0; ; reads++) {
    const now = metaSeqOf((await readOpenCells(store, room, [memberKey])).cells.get(memberKey))
    if (now === seq) return cells
    if (reads === META_PAGED_READS) break
    seq = now
    const read = await readMetaCellPages(store, room, memberMetaCellPrefix(id))
    cells = read.byMember.get(id) ?? []
    if (read.cut.size === 0) return cells
  }
  const read = await store.reads.readCells(room.id, room.inc, { prefix: memberMetaCellPrefix(id) })
  if (read.kind === 'stale-incarnation') throw roomClosedError(room.id)
  return Array.from(read.cells)
}

function metaSeqOf(record: Uint8Array | undefined): number | undefined {
  if (record === undefined) return undefined
  return memberRecordOf(record).metaSeq
}

/** The member's meta from its generation's cells, sorted a run at a time, then
 *  merged and built a slice per turn. A newer generation among the cells is a
 *  replace that committed after the record was read, which may have dropped the
 *  record's: the meta is read from it. */
async function memberMetaOf(id: string, recordGen: number, cells: MemberMetaCells): Promise<ParticipantMeta> {
  let gen = recordGen
  for (const [cellKey] of cells) gen = Math.max(gen, memberMetaGenOfCellKey(id, cellKey))
  const prefix = memberMetaGenPrefix(id, gen)
  const runs: RoomMetaEntry[][] = []
  const slice = new Slice()
  for (let at = 0; at < cells.length; at += CELL_PAGE_SIZE) {
    runs.push(metaRun(cells.slice(at, at + CELL_PAGE_SIZE), prefix))
    if (slice.over) await slice.next()
  }
  const entries = await mergeRuns(runs)
  const meta: ParticipantMeta = {}
  for (const [i, [key, value]] of entries.entries()) {
    Object.defineProperty(meta, key, {
      value,
      enumerable: true,
      configurable: true,
      writable: true,
    })
    if (i % CELL_PAGE_SIZE === 0 && slice.over) await slice.next()
  }
  return freezeMeta(meta)
}
