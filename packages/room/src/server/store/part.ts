export {
  TAKE_PART,
  RELEASE_PART,
  ASK_PART,
  ANSWER_PART,
  CLOSE_PART,
  takePart,
  releasePart,
  releasePartsOf,
  releasesOf,
  readPart,
  readOpenParts,
  savePart,
  confirmSave,
  answerPart,
  closePart,
  partRecordIn,
}

// Who hosts each part of a room (`RoomPart`), one record per name. Its host saves what the
// servers share, so a close asks it to save first, and closes nothing where it can't. Then it
// waits for the host to leave, and for a while where the host stopped without a word: until
// then the record says `closing`, and nobody hosts or opens the part.

import type { CellExpectation, OperationTx, RoomOperation } from '../../backend/contract.js'
import type { RoomStore } from '../../backend/RoomStore.js'
import { getRoomPlane } from '../../backend/plane.js'
import type { HostHolder, PartRecord } from '../../shared/protocol.js'
import { fieldsOf, partRecordOf } from '../../shared/readers.js'
import { PART_ANSWER_MS, PART_CLOSING_MS } from '../common/constants.js'
import type { RoomIncarnationId } from '../common/protocol.js'
import { decodeRoomRecord, encodeRoomRecord } from '../lanes/lanes.js'
import { PARTS_CELL_KEY, PART_CELL_PREFIX, partCellKey, partNameOf } from './cells.js'
import { readOpenCells, readPrefix } from './cellStore.js'
import { eachInFlight } from './inFlight.js'
import { runOperation } from './operations.js'
import { leaseHosting, runHosted, type LeaseState, type RoomLease } from './RoomLease.js'

const NEVER_HOSTED: PartRecord = { turn: 0, closes: 0, holder: null }

function partRecordIn(raw: Uint8Array | undefined): PartRecord | null {
  if (raw === undefined) return null
  const fields = fieldsOf(decodeRoomRecord(raw), "A part's record")
  const record = partRecordOf(fields)
  if (record.holder !== null) record.holder = { ...fieldsOf(fields.holder, "A part's holder"), ...record.holder }
  return { ...fields, ...record }
}

type TakePartArgs = {
  name: string
  /** How often the part was closed as the taker opened it, null where it opens it now. */
  closes: number | null
  lease: LeaseState
  /** The taker's own, never used before. */
  claim: string
  server: string | null
  /** The claim whose server was found gone: taken from it though its lease is there. */
  gone: string | null
}

/** The part's record once it ran: held by `claim`, unless another server hosts the part or
 *  it was closed. A host that let a close lapse is gone. */
const TAKE_PART: RoomOperation<'takePart', TakePartArgs, PartRecord | 'lease-lost'> = {
  name: 'takePart',
  plan(tx, { name, closes, lease, claim, server, gone }) {
    const leaseWrites = leaseHosting(lease, tx)
    if (leaseWrites === null) return 'lease-lost'
    const record = partRecordIn(tx.cell(partCellKey(name))) ?? NEVER_HOSTED
    const { holder, closing, refused, ...rest } = record
    if (closes !== null && closes < record.closes) return record
    if (closing !== undefined && closing > tx.now) return record
    const isHosted = holder !== null && closing === undefined
    if (isHosted && holder.claim !== gone && holder.lease !== lease.id) return record
    for (const mutation of leaseWrites) tx.write(mutation)
    tx.write({ key: PARTS_CELL_KEY, bytes: new Uint8Array() })
    const taker: HostHolder = { claim, lease: lease.id }
    if (server !== null) taker.server = server
    // A failover may have lost closes that the taker knows of
    const closed = Math.max(record.closes, closes ?? 0)
    const turn = Math.max(record.turn, closed) + 1
    return partChanged(tx, name, { ...rest, turn, closes: closed, holder: taker })
  },
}

type ReleasePartArgs = {
  name: string
  claim: string
  /** Its server is gone, and what it was saving may still arrive. */
  isGone: boolean
  /** Its server saved all that it got as the host. */
  isSaved: boolean
}

/** The part's record once `claim` hosts it no longer. */
const RELEASE_PART: RoomOperation<'releasePart', ReleasePartArgs, PartRecord | null> = {
  name: 'releasePart',
  plan(tx, { name, claim, isGone, isSaved }) {
    const record = partRecordIn(tx.cell(partCellKey(name)))
    if (record?.holder?.claim !== claim) return record
    const { closing, asked, refused, ...rest } = record
    const released: PartRecord = { ...rest, holder: null }
    if (isGone && closing !== undefined) released.closing = closing
    if (isSaved) {
      released.turn++
      released.saved = { turn: released.turn, claim }
    }
    return partChanged(tx, name, released)
  },
}

/** Asks the part's host, if there is one, to save; the part's record then. */
const ASK_PART: RoomOperation<'askPart', { name: string }, PartRecord | null> = {
  name: 'askPart',
  plan(tx, { name }) {
    const record = partRecordIn(tx.cell(partCellKey(name)))
    if (record === null || record.holder === null || record.closing !== undefined || record.asked) return record
    const { refused, ...rest } = record
    return partChanged(tx, name, { ...rest, turn: record.turn + 1, asked: true })
  },
}

type AnswerPartArgs = {
  name: string
  claim: string
  /** Why the host can't save, null once it did. */
  refused: string | null
}

/** The part's record once the host `claim` answered `ASK_PART`. */
const ANSWER_PART: RoomOperation<'answerPart', AnswerPartArgs, PartRecord | null> = {
  name: 'answerPart',
  plan(tx, { name, claim, refused }) {
    const record = partRecordIn(tx.cell(partCellKey(name)))
    if (record?.holder?.claim !== claim || !record.asked) return record
    const { asked, ...rest } = record
    const answered: PartRecord = { ...rest, turn: record.turn + 1 }
    if (refused !== null) answered.refused = refused
    else answered.saved = { turn: record.turn, claim }
    return partChanged(tx, name, answered)
  },
}

/** Closes the part for every server that has it open; its record then, null where nobody
 *  ever had. */
const CLOSE_PART: RoomOperation<'closePart', { name: string }, PartRecord | null> = {
  name: 'closePart',
  plan(tx, { name }) {
    const record = partRecordIn(tx.cell(partCellKey(name)))
    if (record === null) return null
    const { turn, closes, holder, closing, asked, refused, ...rest } = record
    const closed: PartRecord = { ...rest, turn: turn + 1, closes: closes + 1, holder }
    if (holder !== null) closed.closing = tx.now + PART_CLOSING_MS
    else if (closing !== undefined) closed.closing = closing
    return partChanged(tx, name, closed)
  },
}

function partChanged(tx: OperationTx, name: string, record: PartRecord): PartRecord {
  tx.write({ key: partCellKey(name), bytes: encodeRoomRecord(record) })
  tx.commit(encodeRoomRecord({ __r: 'part', name, ...partRecordOf(record) }))
  return record
}

async function takePart(
  store: RoomStore,
  room: RoomIncarnationId,
  lease: RoomLease,
  taker: Omit<TakePartArgs, 'lease'>,
): Promise<PartRecord> {
  const { value } = await runHosted(lease, (state) => runOperation(store, room, TAKE_PART, { ...taker, lease: state }))
  return value
}

async function releasePart(
  store: RoomStore,
  room: RoomIncarnationId,
  args: ReleasePartArgs,
): Promise<PartRecord | null> {
  const { value } = await runOperation(store, room, RELEASE_PART, args)
  return value
}

async function answerPart(store: RoomStore, room: RoomIncarnationId, args: AnswerPartArgs): Promise<PartRecord | null> {
  const { value } = await runOperation(store, room, ANSWER_PART, args)
  return value
}

/** Nobody hosts what servers hosted under `leases`, which ended. */
async function releasePartsOf(store: RoomStore, room: RoomIncarnationId, leases: readonly string[]): Promise<void> {
  const parts = await readPrefix(store, room, PART_CELL_PREFIX)
  await eachInFlight(releasesOf(parts, leases), async (release) => {
    await releasePart(store, room, release)
  })
}

/** The release of each part in `cells` that a gone server hosted under one of `leases`. */
function releasesOf(cells: ReadonlyMap<string, Uint8Array>, leases: readonly string[]): ReleasePartArgs[] {
  const releases: ReleasePartArgs[] = []
  for (const [key, raw] of cells) {
    const holder = partRecordIn(raw)?.holder
    if (!holder || !leases.includes(holder.lease)) continue
    releases.push({ name: partNameOf(key), claim: holder.claim, isGone: true, isSaved: false })
  }
  return releases
}

/** `unchanged` holds in the store until a server comes to host another part. */
type OpenParts = { names: string[]; unchanged: CellExpectation }

/** The parts that a server hosts, or may still save. */
async function readOpenParts(store: RoomStore, room: RoomIncarnationId): Promise<OpenParts> {
  const { versions, now } = await readOpenCells(store, room, [PARTS_CELL_KEY])
  const version = versions.get(PARTS_CELL_KEY) ?? null
  const names: string[] = []
  const unchanged = { key: PARTS_CELL_KEY, version }
  if (version === null) return { names, unchanged }
  for (const [key, raw] of await readPrefix(store, room, PART_CELL_PREFIX)) {
    const record = partRecordIn(raw)
    if (record !== null && isOpen(record, now)) names.push(partNameOf(key))
  }
  return { names, unchanged }
}

/** A host that let a close lapse is gone. */
function isOpen({ holder, closing }: PartRecord, now: number): boolean {
  if (closing !== undefined) return closing > now
  return holder !== null
}

/** `now` is the authority's time. */
type PartRead = { record: PartRecord | null; now: number }

async function readPart(store: RoomStore, room: RoomIncarnationId, name: string): Promise<PartRead> {
  const key = partCellKey(name)
  const { cells, now } = await readOpenCells(store, room, [key])
  return { record: partRecordIn(cells.get(key)), now }
}

const ASK_AGAIN_MS = 100

/** Resolves once the part's host has saved what the servers share, and throws where it can't.
 *  A host that doesn't answer is gone. */
async function savePart(store: RoomStore, room: RoomIncarnationId, name: string): Promise<void> {
  const { value } = await runOperation(store, room, ASK_PART, { name })
  const until = Date.now() + PART_ANSWER_MS
  let record = value
  while (record?.asked && Date.now() < until) {
    await new Promise((resolve) => setTimeout(resolve, ASK_AGAIN_MS))
    const read = await readPart(store, room, name)
    record = read.record
  }
  if (record?.refused !== undefined) throw refusedError(name, record.refused)
}

/** Whether the part's host saved what this server handed in, which opened the part after `closes` closes. False where
 *  nobody says so: another server took over, the part closed, or no answer came. Throws where the host can't save. */
async function confirmSave(
  store: RoomStore,
  room: RoomIncarnationId,
  name: string,
  closes: number | null,
): Promise<boolean> {
  const until = Date.now() + PART_ANSWER_MS
  const here = getRoomPlane().signs?.server
  const { value, commit } = await runOperation(store, room, ASK_PART, { name })
  let askedClaim = value?.holder?.claim
  // A request already in progress may predate what was handed in. Any later one covers it.
  let needed = value?.turn ?? 0
  if (commit === undefined) needed++
  let record = value
  while (record && Date.now() < until) {
    const { holder, closing, refused, saved } = record
    if (saved && saved.claim === askedClaim && saved.turn >= needed) return true
    askedClaim ??= holder?.claim
    if (holder && holder.claim !== askedClaim) {
      // Another server took over, and may lack what was handed in
      if (here === undefined || holder.server !== here) return false
      askedClaim = holder.claim
    }
    if (refused !== undefined) throw refusedError(name, refused)
    if (closing === undefined && closes !== null && record.closes > closes) return false
    if (holder && closing === undefined && !record.asked) {
      record = (await runOperation(store, room, ASK_PART, { name })).value
      continue
    }
    await new Promise((resolve) => setTimeout(resolve, ASK_AGAIN_MS))
    record = (await readPart(store, room, name)).record
  }
  return false
}

function refusedError(name: string, refused: string): Error {
  return new Error(`"${name}" can't be saved, so it stays open: ${refused}`)
}

/** Closes the part, and resolves once its host has left it, or `PART_CLOSING_MS` later. */
async function closePart(store: RoomStore, room: RoomIncarnationId, name: string): Promise<void> {
  const { value } = await runOperation(store, room, CLOSE_PART, { name })
  let isClosing = value?.closing !== undefined
  while (isClosing) {
    await new Promise((resolve) => setTimeout(resolve, ASK_AGAIN_MS))
    const { record, now } = await readPart(store, room, name)
    isClosing = record?.closing !== undefined && record.closing > now
  }
}
