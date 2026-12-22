export {
  initSchema,
  listWithHead,
  readListedEntry,
  readUnsentListing,
  settleListing,
  resendListing,
  relistOver,
  readLiveHead,
  deleteLapsedHead,
  listOrphanIncarnations,
  hasIncarnation,
  nextMaintenanceDeadline,
  compareExchangeHead,
  readCells,
  heldCell,
  readExpiringCells,
  writeExpiringCell,
  deleteExpiredCells,
  readCellPage,
  readOrder,
  compareExchangeCells,
  dropCellPrefix,
  advanceOrder,
  dropLaneOrderRows,
  dropIncarnationRows,
  keyRange,
  storeHandoff,
  listHandoffs,
  deleteHandoff,
  storeAnswer,
  readStoredAnswer,
  recordAnswerLoss,
  deleteExpiredAnswers,
}

export type { CellPage, Handoff, ListingPlace, AnswerKey, KeptAnswer }

// Room-DO `transactionSync` makes head exchanges, cell batches, and order
// advance atomic under authority time.

import {
  CELL_PAGE_SIZE,
  type CellCounter,
  type CellsExchange,
  type CellsExchangeResult,
  type HeadExpectation,
  type HeadNext,
  type CellSelection,
  type CellsBeside,
  type CellsRead,
  type ExpiringCell,
  type ExpiringCellsRead,
  type StaleIncarnation,
  type DirectoryEntry,
} from '../backend/contract.js'
import {
  blobColumn,
  dropLeaseScopes,
  initLeaseSchema,
  integerColumn,
  nextLeaseSweep,
  nullableIntegerColumn,
  nullableTextColumn,
  textColumn,
  type LeaseOrder,
  type SqlRow,
  type SqlStore,
} from 'telefunc/__internal'
import { incarnationScopes } from './routes.js'
import {
  countCell,
  encodeCellCounter,
  hasLapsed,
  type HeldCell,
  headExpectationHolds,
  isOpenIncarnation,
  materializeHead,
  nextOrdering,
  type StoredHead,
} from '../backend/semantics.js'
import type { OrderingInfo } from 'telefunc/__internal'
import { binaryLaneKeyPrefix, encodeLaneKey } from '../backend/laneKey.js'
import { assert } from '../utils/assert.js'

/** A head exchange's result, with the stored head: the authority hands out its public view. */
type HeadExchangeOutcome =
  | { kind: 'committed'; head: StoredHead }
  | {
      kind: 'conflict'
      current: StoredHead | null
    }

function initSchema(sql: SqlStore): void {
  // The DO is the room: `head` is one row or absent; `gen` is each installed
  // incarnation's last cell version. `listing` is the room's listing, one row or none.
  sql.exec(`
    CREATE TABLE IF NOT EXISTS head
      (id INTEGER PRIMARY KEY CHECK (id = 1), rev TEXT NOT NULL, inc TEXT, state TEXT NOT NULL, config BLOB NOT NULL,
       lease_id TEXT, lease_until INTEGER, expires_at INTEGER);
    CREATE TABLE IF NOT EXISTS gen (inc TEXT PRIMARY KEY, revision INTEGER NOT NULL);
    CREATE TABLE IF NOT EXISTS cell
      (inc TEXT NOT NULL, key TEXT NOT NULL, bytes BLOB NOT NULL, version INTEGER NOT NULL, lapses_at INTEGER,
       PRIMARY KEY (inc, key));
    CREATE TABLE IF NOT EXISTS expiring_cell
      (inc TEXT NOT NULL, key TEXT NOT NULL, bytes BLOB NOT NULL, expires_at INTEGER NOT NULL, PRIMARY KEY (inc, key));
    CREATE INDEX IF NOT EXISTS expiring_cell_expires_at ON expiring_cell(expires_at);
    CREATE TABLE IF NOT EXISTS ord
      (inc TEXT NOT NULL, domain TEXT NOT NULL, seq INTEGER NOT NULL, ts INTEGER NOT NULL, PRIMARY KEY (inc, domain));
    CREATE TABLE IF NOT EXISTS rt_manifest
      (inc TEXT NOT NULL, lane_key TEXT NOT NULL, track TEXT, size INTEGER NOT NULL, seq INTEGER NOT NULL,
       ts INTEGER NOT NULL, owner TEXT, PRIMARY KEY (inc, lane_key));
    CREATE INDEX IF NOT EXISTS rt_manifest_track ON rt_manifest(inc, track, lane_key);
    CREATE TABLE IF NOT EXISTS rt_chunk
      (inc TEXT NOT NULL, lane_key TEXT NOT NULL, i INTEGER NOT NULL, bytes BLOB NOT NULL,
       PRIMARY KEY (inc, lane_key, i));
    CREATE TABLE IF NOT EXISTS handoff
      (inc TEXT NOT NULL, seq INTEGER NOT NULL, lane_key TEXT NOT NULL, ts INTEGER NOT NULL, payload BLOB NOT NULL,
       resume_at INTEGER NOT NULL, PRIMARY KEY (inc, lane_key, seq));
    CREATE TABLE IF NOT EXISTS stored_answer
      (scope TEXT NOT NULL, holder TEXT NOT NULL, grant_id INTEGER NOT NULL, seq INTEGER NOT NULL, inc TEXT NOT NULL,
       commit_seq INTEGER, answer BLOB NOT NULL, lost TEXT, kept_until INTEGER NOT NULL,
       PRIMARY KEY (scope, holder, grant_id, seq));
    CREATE INDEX IF NOT EXISTS stored_answer_kept_until ON stored_answer(kept_until);
    CREATE TABLE IF NOT EXISTS listing
      (id INTEGER PRIMARY KEY CHECK (id = 1), room_id TEXT NOT NULL, inc_tag TEXT, bucket TEXT NOT NULL,
       version INTEGER NOT NULL, due_at INTEGER);
  `)
  initLeaseSchema(sql)
}

/** The room's listing, as its region's directory is to show it: the incarnation its head
 *  lists, or none. `version` counts its changes; `dueAt` is when the alarm sends it, null
 *  once the directory has this version. */
type Listing = {
  roomId: string
  incTag: string | null
  bucket: string
  version: number
  dueAt: number | null
}

/** Where a room is listed: its id, and the bucket of the call that first lists it, whose
 *  region's directory lists it for good, as the authority itself never moves. */
type ListingPlace = { roomId: string; bucket: string }

function readListingRow(sql: SqlStore): Listing | null {
  const row = sql.exec('SELECT room_id, inc_tag, bucket, version, due_at FROM listing WHERE id = 1').toArray()[0]
  if (row === undefined) return null
  return {
    roomId: textColumn(row, 'room_id'),
    incTag: nullableTextColumn(row, 'inc_tag'),
    bucket: textColumn(row, 'bucket'),
    version: integerColumn(row, 'version'),
    dueAt: nullableIntegerColumn(row, 'due_at'),
  }
}

/** Lists what `head` lists, an open or closing incarnation, or nothing: a
 *  change is a new version, due `now`. */
function listWithHead(sql: SqlStore, head: StoredHead | null, now: number, place?: ListingPlace): void {
  let incTag: string | null = null
  if (head !== null && head.state !== 'closed') incTag = head.currentInc
  const listing = readListingRow(sql)
  if ((listing?.incTag ?? null) === incTag) return
  const at = listing ?? place
  // A room never listed has nothing to unlist; one listed has its place.
  if (at === undefined) return
  sql.exec(
    'INSERT OR REPLACE INTO listing (id, room_id, inc_tag, bucket, version, due_at) VALUES (1, ?, ?, ?, ?, ?)',
    at.roomId,
    incTag,
    at.bucket,
    (listing?.version ?? 0) + 1,
    now,
  )
}

/** What the alarm lists once a head lapsed. */
function settleListing(sql: SqlStore, now: number): void {
  listWithHead(sql, readLiveHead(sql, now), now)
}

/** The incarnation the listing names, at its version. */
function readListedEntry(sql: SqlStore): Omit<DirectoryEntry, 'roomId'> | undefined {
  const listing = readListingRow(sql)
  if (listing === null || listing.incTag === null) return undefined
  return { incTag: listing.incTag, version: String(listing.version) }
}

/** The listing while its directory may not have its version: the alarm
 *  sends it at `dueAt`, any send before. */
function readUnsentListing(sql: SqlStore): Listing | null {
  const listing = readListingRow(sql)
  if (listing === null || listing.dueAt === null) return null
  return listing
}

/** `version` is due again at `dueAt`, or never (null) once the directory
 *  has it; a newer version stays due. */
function resendListing(sql: SqlStore, version: number, dueAt: number | null): void {
  sql.exec('UPDATE listing SET due_at = ? WHERE id = 1 AND version = ?', dueAt, version)
}

/** A new version of a listing the directory has, due `now`, unless it is at
 *  `readVersion`: the directory was found showing that version, which the listing moved
 *  past, as after a call delivered later than its successors. */
function relistOver(sql: SqlStore, readVersion: number, now: number): void {
  sql.exec(
    'UPDATE listing SET version = version + 1, due_at = ? WHERE id = 1 AND due_at IS NULL AND version IS NOT ?',
    now,
    readVersion,
  )
}

/** The strings of `column` starting with `prefix`, past `cursor` if given, as a range, so
 *  a query seeks its index instead of scanning. */
function keyRange(column: string, prefix: string, cursor?: string): { where: string; args: string[] } {
  let range: { where: string; args: string[] }
  if (cursor === undefined) range = { where: `${column} >= ?`, args: [prefix] }
  else range = { where: `${column} > ?`, args: [cursor] }
  const end = prefixEnd(prefix)
  if (end !== null) {
    range.where += ` AND ${column} < ?`
    range.args.push(end)
  }
  return range
}

/** The least string above every string starting with `prefix` (TEXT
 *  compares by code point), or null for none. */
function prefixEnd(prefix: string): string | null {
  const codePoints = [...prefix]
  for (let last = codePoints.pop(); last !== undefined; last = codePoints.pop()) {
    const point = last.codePointAt(0)
    assert(point !== undefined)
    const next = point + 1
    if (next === 0xd800) return codePoints.join('') + String.fromCodePoint(0xe000)
    if (next <= 0x10ffff) return codePoints.join('') + String.fromCodePoint(next)
  }
  return null
}

/** A lapsed tombstone reads absent; `now` is authority time. */
function readLiveHead(sql: SqlStore, now: number): StoredHead | null {
  const row = sql
    .exec('SELECT rev, inc, state, config, lease_id, lease_until, expires_at FROM head WHERE id = 1')
    .toArray()[0]
  if (row === undefined) return null
  const expiresAt = nullableIntegerColumn(row, 'expires_at')
  if (expiresAt !== null && expiresAt <= now) return null
  const head: StoredHead = {
    rev: textColumn(row, 'rev'),
    currentInc: nullableTextColumn(row, 'inc'),
    state: headState(row),
    config: new Uint8Array(blobColumn(row, 'config')),
    expiresAt,
  }
  const leaseId = nullableTextColumn(row, 'lease_id')
  const leaseUntil = nullableIntegerColumn(row, 'lease_until')
  if (leaseId !== null && leaseUntil !== null) head.closeLease = { id: leaseId, until: leaseUntil }
  return head
}

function headState(row: SqlRow): StoredHead['state'] {
  const state = textColumn(row, 'state')
  if (state === 'open' || state === 'closing' || state === 'closed') return state
  throw new Error(`The head row holds the state '${state}', which no head has`)
}

/** A lapsed head is reclaimed here: this backend has no native head TTL. */
function deleteLapsedHead(sql: SqlStore, now: number): void {
  sql.exec('DELETE FROM head WHERE id = 1 AND expires_at IS NOT NULL AND expires_at <= ?', now)
}

/** Installed incarnations other than `currentInc`. */
function listOrphanIncarnations(sql: SqlStore, currentInc: string | null): string[] {
  return sql
    .exec('SELECT inc FROM gen WHERE inc IS NOT ?', currentInc)
    .toArray()
    .map((row) => textColumn(row, 'inc'))
}

/** Whether `inc`'s incarnation is stored: `dropIncarnationRows` deletes it with its routes. */
function hasIncarnation(sql: SqlStore, inc: string): boolean {
  return sql.exec('SELECT 1 FROM gen WHERE inc = ?', inc).toArray().length > 0
}

/** When the alarm's sweep next has work: `now` while an orphaned incarnation waits, else
 *  the first lapse of a head, a close lease, an expiring cell or a stored answer, the
 *  listing's next send, or when a route's session DO may be dropped, or null for none. */
function nextMaintenanceDeadline(sql: SqlStore, now: number): number | null {
  if (listOrphanIncarnations(sql, readLiveHead(sql, now)?.currentInc ?? null).length > 0) return now
  // Cloudflare's SQLite caps a compound SELECT at five terms.
  const deadlines = sql
    .exec(`
      SELECT
        (SELECT MIN(expires_at) FROM head) AS head_exp,
        -- A close lease has run out once authority time passed its end.
        (SELECT MIN(lease_until) + 1 FROM head WHERE state = 'closing') AS close_exp,
        (SELECT MIN(expires_at) FROM expiring_cell) AS cell_exp,
        (SELECT MIN(due_at) FROM listing) AS list_due,
        (SELECT MIN(resume_at) FROM handoff) AS handoff_at,
        (SELECT MIN(kept_until) FROM stored_answer) AS answer_exp
    `)
    .one()
  let next = nextLeaseSweep(sql)
  for (const column of Object.keys(deadlines)) {
    const deadline = nullableIntegerColumn(deadlines, column)
    if (deadline !== null && (next === null || deadline < next)) next = deadline
  }
  return next
}

/** Called inside `transactionSync`; a lost race returns the current head. */
function compareExchangeHead(
  sql: SqlStore,
  expected: HeadExpectation,
  next: HeadNext,
  now: number,
): HeadExchangeOutcome {
  const current = readLiveHead(sql, now)
  if (!headExpectationHolds(expected, current, now)) return { kind: 'conflict', current }
  return { kind: 'committed', head: storeHead(sql, next, now) }
}

function storeHead(sql: SqlStore, next: HeadNext, now: number): StoredHead {
  const head = materializeHead(next, now)
  sql.exec(
    'INSERT OR REPLACE INTO head (id, rev, inc, state, config, lease_id, lease_until, expires_at) ' +
      'VALUES (1, ?, ?, ?, ?, ?, ?, ?)',
    head.rev,
    head.currentInc,
    head.state,
    head.config,
    head.closeLease?.id ?? null,
    head.closeLease?.until ?? null,
    head.expiresAt,
  )
  // A new incarnation is registered inside the exchange that names it, and counted there.
  if (head.currentInc !== null) {
    sql.exec('INSERT OR IGNORE INTO gen (inc, revision) VALUES (?, 0)', head.currentInc)
    if (next.counts !== undefined) {
      const counted = compareExchangeCells(
        sql,
        head.currentInc,
        { expect: [], mutations: [], counts: next.counts },
        now,
      )
      assert(counted.kind === 'committed') // the head just stored names it
    }
  }
  return head
}

/** `lapsesAt`: the authority time a cell written with `lapsesInMs` lapses at. */
type CellRow = { key: string; bytes: ArrayBuffer; version: number; lapsesAt: number | null }

const CELL_COLUMNS = 'key, bytes, version, lapses_at'

function cellRecord(row: SqlRow): CellRow {
  return {
    key: textColumn(row, 'key'),
    bytes: blobColumn(row, 'bytes'),
    version: integerColumn(row, 'version'),
    lapsesAt: nullableIntegerColumn(row, 'lapses_at'),
  }
}

/** A prefix read's page, with the cursor its next page reads after while cells may remain. */
type CellPage = (Extract<CellsRead, { kind: 'read' }> & { cursor?: string }) | StaleIncarnation

/** Rows of `inc` read at `now`, and the cells to read beside them. */
type RowsRead = { inc: string; rows: CellRow[]; now: number; beside: CellsBeside | undefined }

function cellPage(sql: SqlStore, read: RowsRead): Extract<CellPage, { kind: 'read' }> {
  const { rows, now } = read
  const page: Extract<CellPage, { kind: 'read' }> = {
    kind: 'read',
    cells: new Map(rows.map((row) => [row.key, new Uint8Array(row.bytes)])),
    versions: new Map(rows.map((row) => [row.key, String(row.version)])),
    now,
    lapsed: new Set(rows.filter((row) => rowLapsed(row, now)).map((row) => row.key)),
  }
  const beside = cellsBeside(sql, read)
  if (beside !== undefined) page.beside = beside
  return page
}

/** By the key of each row under `beside.of` whose reference is there, the
 *  cell it names, `null` where it is absent or lapsed; undefined for a read
 *  with nothing to read beside its rows. */
function cellsBeside(sql: SqlStore, { inc, rows, now, beside }: RowsRead): Map<string, Uint8Array | null> | undefined {
  if (beside === undefined) return undefined
  const besides = new Map<string, Uint8Array | null>()
  for (const { key } of rows) {
    if (!key.startsWith(beside.of)) continue
    const reference = cellRow(sql, inc, beside.reference + key.slice(beside.of.length))
    if (reference === undefined) continue
    const target = cellRow(sql, inc, beside.target + referenceDecoder.decode(reference.bytes))
    if (target === undefined || rowLapsed(target, now)) besides.set(key, null)
    else besides.set(key, new Uint8Array(target.bytes))
  }
  return besides
}

const referenceDecoder = new TextDecoder()

function rowLapsed(row: CellRow, now: number): boolean {
  return hasLapsed(row.lapsesAt ?? undefined, now)
}

function cellRow(sql: SqlStore, inc: string, key: string): CellRow | undefined {
  const row = sql.exec(`SELECT ${CELL_COLUMNS} FROM cell WHERE inc = ? AND key = ?`, inc, key).toArray()[0]
  if (row === undefined) return undefined
  return cellRecord(row)
}

/** The cell `key` as a commit's check of its required cells finds it (`unheldRequiredCell()`). */
function heldCell(sql: SqlStore, inc: string, key: string, now: number): HeldCell | undefined {
  const row = cellRow(sql, inc, key)
  return row && { bytes: new Uint8Array(row.bytes), lapsed: rowLapsed(row, now) }
}

function selectCellRows(sql: SqlStore, inc: string, sel: CellSelection): CellRow[] {
  if (sel.kind === 'keys') return sel.keys.flatMap((key) => cellRow(sql, inc, key) ?? [])
  const range = keyRange('key', sel.prefix)
  return sql
    .exec(`SELECT ${CELL_COLUMNS} FROM cell WHERE inc = ? AND ${range.where}`, inc, ...range.args)
    .toArray()
    .map(cellRecord)
}

/** Reads stay available while closing; a stale incarnation is one the head
 *  is absent for or doesn't name. */
function readCells(sql: SqlStore, inc: string, sel: CellSelection, now: number): CellsRead {
  const head = readLiveHead(sql, now)
  if (head === null || head.currentInc !== inc) return { kind: 'stale-incarnation' }
  return cellPage(sql, { inc, rows: selectCellRows(sql, inc, sel), now, beside: sel.beside })
}

/** The expiring cells of `keys` that haven't expired; the alarm deletes the others. */
function readExpiringCells(sql: SqlStore, inc: string, keys: readonly string[], now: number): ExpiringCellsRead {
  const head = readLiveHead(sql, now)
  if (head === null || head.currentInc !== inc) return { kind: 'stale-incarnation' }
  const cells = new Map<string, Uint8Array>()
  for (const key of keys) {
    const row = sql
      .exec('SELECT bytes FROM expiring_cell WHERE inc = ? AND key = ? AND expires_at > ?', inc, key, now)
      .toArray()[0]
    if (row !== undefined) cells.set(key, new Uint8Array(blobColumn(row, 'bytes')))
  }
  return { kind: 'read', cells }
}

function writeExpiringCell(
  sql: SqlStore,
  {
    inc,
    cell,
    now,
  }: {
    inc: string
    cell: ExpiringCell
    now: number
  },
): void {
  const { key, bytes, ttlMs } = cell
  sql.exec(
    'INSERT OR REPLACE INTO expiring_cell (inc, key, bytes, expires_at) VALUES (?, ?, ?, ?)',
    inc,
    key,
    bytes,
    now + ttlMs,
  )
}

function deleteExpiredCells(sql: SqlStore, now: number): void {
  sql.exec('DELETE FROM expiring_cell WHERE expires_at <= ?', now)
}

/** A page of the cells under `prefix`, after `cursor`. */
type CellPageRead = {
  inc: string
  prefix: string
  cursor: string | undefined
  now: number
  beside: CellsBeside | undefined
}

function readCellPage(sql: SqlStore, { inc, prefix, cursor, now, beside }: CellPageRead): CellPage {
  const head = readLiveHead(sql, now)
  if (head === null || head.currentInc !== inc) return { kind: 'stale-incarnation' }
  const range = keyRange('key', prefix, cursor)
  const rows = sql
    .exec(
      `SELECT ${CELL_COLUMNS} FROM cell WHERE inc = ? AND ${range.where} ORDER BY key LIMIT ?`,
      inc,
      ...range.args,
      CELL_PAGE_SIZE,
    )
    .toArray()
    .map(cellRecord)
  const page = cellPage(sql, { inc, rows, now, beside })
  const last = rows[CELL_PAGE_SIZE - 1]
  if (last !== undefined) page.cursor = last.key
  return page
}

function readRevision(sql: SqlStore, inc: string): number {
  const row = sql.exec('SELECT revision FROM gen WHERE inc = ?', inc).toArray()[0]
  if (row === undefined) return 0
  return integerColumn(row, 'revision')
}

function cellVersion(sql: SqlStore, inc: string, key: string): string | null {
  const row = sql.exec('SELECT version FROM cell WHERE inc = ? AND key = ?', inc, key).toArray()[0]
  if (row === undefined) return null
  return String(integerColumn(row, 'version'))
}

/** A cell's write: `bytes` null deletes it, and `lapsesAt` is null for a cell that never lapses. */
type CellWrite = {
  inc: string
  key: string
  bytes: Uint8Array | null
  version: number
  lapsesAt: number | null
}

function writeCell(sql: SqlStore, { inc, key, bytes, version, lapsesAt }: CellWrite): void {
  if (bytes === null) sql.exec('DELETE FROM cell WHERE inc = ? AND key = ?', inc, key)
  else {
    sql.exec(
      'INSERT OR REPLACE INTO cell (inc, key, bytes, version, lapses_at) VALUES (?, ?, ?, ?, ?)',
      inc,
      key,
      bytes,
      version,
      lapsesAt,
    )
  }
}

/** Deletes the incarnation's cells under `prefix`. */
function dropCellPrefix(sql: SqlStore, inc: string, prefix: string): void {
  const range = keyRange('key', prefix)
  sql.exec(`DELETE FROM cell WHERE inc = ? AND ${range.where}`, inc, ...range.args)
}

/** Cell writes are all-or-nothing while every expected cell is at its
 *  version, and require an open head. */
function compareExchangeCells(sql: SqlStore, inc: string, exchange: CellsExchange, now: number): CellsExchangeResult {
  const head = readLiveHead(sql, now)
  if (!isOpenIncarnation(head, inc)) return { kind: 'stale-incarnation' }
  if (exchange.expect.some(({ key, version }) => cellVersion(sql, inc, key) !== version)) {
    return { kind: 'conflict' }
  }
  sql.exec('UPDATE gen SET revision = revision + 1 WHERE inc = ?', inc)
  const version = readRevision(sql, inc)
  for (const { key, bytes, lapsesInMs } of exchange.mutations) {
    let lapsesAt: number | null = null
    if (lapsesInMs !== undefined) lapsesAt = now + lapsesInMs
    writeCell(sql, { inc, key, bytes, version, lapsesAt })
  }
  const counters = new Map<string, CellCounter>()
  for (const count of exchange.counts ?? []) {
    const current = cellRow(sql, inc, count.key)
    let currentBytes: Uint8Array | undefined
    if (current !== undefined) currentBytes = new Uint8Array(current.bytes)
    const counted = countCell(currentBytes, count, now)
    if (counted === null) continue
    if (counted.written) {
      writeCell(sql, {
        inc,
        key: count.key,
        bytes: encodeCellCounter(counted.counter),
        version,
        lapsesAt: null,
      })
    }
    counters.set(count.key, counted.counter)
  }
  return { kind: 'committed', counters }
}

function readOrder(sql: SqlStore, inc: string, domain: string): OrderingInfo | null {
  const row = sql.exec('SELECT seq, ts FROM ord WHERE inc = ? AND domain = ?', inc, domain).toArray()[0]
  if (row === undefined) return null
  return { seq: integerColumn(row, 'seq'), timestamp: integerColumn(row, 'ts') }
}

/** `seq` strictly increases for the lifetime of a domain instance. */
function advanceOrder(sql: SqlStore, inc: string, domain: string, now: number): OrderingInfo {
  const mark = nextOrdering(readOrder(sql, inc, domain) ?? undefined, now)
  sql.exec(
    'INSERT OR REPLACE INTO ord (inc, domain, seq, ts) VALUES (?, ?, ?, ?)',
    inc,
    domain,
    mark.seq,
    mark.timestamp,
  )
  return mark
}

/** A member's binary lanes are a primary-key range: their keys share its prefix. */
function dropLaneOrderRows(sql: SqlStore, inc: string, member: string): void {
  const range = keyRange('domain', binaryLaneKeyPrefix(member))
  sql.exec(
    `DELETE FROM ord WHERE inc = ? AND (domain = ? OR (${range.where}))`,
    inc,
    encodeLaneKey({ kind: 'inbox', member }),
    ...range.args,
  )
}

function dropIncarnationRows(sql: SqlStore, inc: string): void {
  for (const table of ['cell', 'expiring_cell', 'ord', 'rt_manifest', 'rt_chunk', 'gen', 'handoff']) {
    sql.exec(`DELETE FROM ${table} WHERE inc = ?`, inc)
  }
  dropLeaseScopes(sql, incarnationScopes(inc))
}

/** A commit stored with its transaction until it was handed on, so a
 *  restart in between hands it on still. */
type Handoff = { inc: string; laneKey: string; seq: number; timestamp: number; payload: Uint8Array }

function storeHandoff(sql: SqlStore, handoff: Handoff, resumeAt: number): void {
  const { inc, laneKey, seq, timestamp, payload } = handoff
  sql.exec(
    'INSERT INTO handoff (inc, seq, lane_key, ts, payload, resume_at) VALUES (?, ?, ?, ?, ?, ?)',
    inc,
    seq,
    laneKey,
    timestamp,
    payload,
    resumeAt,
  )
}

/** Every commit not yet handed on, in the order it was committed. */
function listHandoffs(sql: SqlStore): Handoff[] {
  return sql
    .exec('SELECT inc, seq, lane_key, ts, payload FROM handoff ORDER BY inc, lane_key, seq')
    .toArray()
    .map((row) => ({
      inc: textColumn(row, 'inc'),
      laneKey: textColumn(row, 'lane_key'),
      seq: integerColumn(row, 'seq'),
      timestamp: integerColumn(row, 'ts'),
      payload: new Uint8Array(blobColumn(row, 'payload')),
    }))
}

function deleteHandoff(sql: SqlStore, { inc, laneKey, seq }: Pick<Handoff, 'inc' | 'laneKey' | 'seq'>): void {
  sql.exec('DELETE FROM handoff WHERE inc = ? AND lane_key = ? AND seq = ?', inc, laneKey, seq)
}

/** The write that registered an inbox lease in an operation's transaction: the lease's
 *  scope and holder, and the order the holder sent it under. */
type AnswerKey = { scope: string; holder: string; order: LeaseOrder }
/** What that operation answered, its commit's `seq` if it committed, and why the
 *  commit's hand-on lost it, if it did. */
type KeptAnswer = { answer: Uint8Array; lost: string | null }

/** An operation's answer, kept by `key` until `keptUntil`, with its
 *  commit's `seq` if it committed. */
type StoredAnswerRow = {
  key: AnswerKey
  inc: string
  answer: Uint8Array
  commitSeq: number | null
  keptUntil: number
}

function storeAnswer(sql: SqlStore, { key, inc, answer, commitSeq, keptUntil }: StoredAnswerRow): void {
  const { scope, holder, order } = key
  sql.exec(
    'INSERT INTO stored_answer (scope, holder, grant_id, seq, inc, commit_seq, answer, kept_until) ' +
      'VALUES (?, ?, ?, ?, ?, ?, ?, ?)',
    scope,
    holder,
    order.grant,
    order.seq,
    inc,
    commitSeq,
    answer,
    keptUntil,
  )
}

function readStoredAnswer(sql: SqlStore, { scope, holder, order }: AnswerKey): KeptAnswer | null {
  const row = sql
    .exec(
      'SELECT answer, lost FROM stored_answer WHERE scope = ? AND holder = ? AND grant_id = ? AND seq = ?',
      scope,
      holder,
      order.grant,
      order.seq,
    )
    .toArray()[0]
  if (row === undefined) return null
  return {
    answer: new Uint8Array(blobColumn(row, 'answer')),
    lost: nullableTextColumn(row, 'lost'),
  }
}

/** The hand-on of `inc`'s commit `commitSeq` lost it: the answer of the
 *  operation that committed it says so. */
function recordAnswerLoss(sql: SqlStore, inc: string, commitSeq: number, lost: string): void {
  sql.exec('UPDATE stored_answer SET lost = ? WHERE inc = ? AND commit_seq = ?', lost, inc, commitSeq)
}

function deleteExpiredAnswers(sql: SqlStore, now: number): void {
  sql.exec('DELETE FROM stored_answer WHERE kept_until <= ?', now)
}
