export {
  initSchema,
  listWithHead,
  readListedEntry,
  readUnsentListing,
  resendListing,
  relistOver,
  readLiveHead,
  deleteLapsedHead,
  listOrphanIncarnations,
  hasIncarnation,
  nextMaintenanceDeadline,
  compareExchangeHead,
  readCells,
  storedCells,
  keepCell,
  heldCell,
  readExpiringCells,
  writeExpiringCell,
  deleteExpiredCells,
  readCellPage,
  compareExchangeCells,
  dropCellPrefix,
  dropIncarnationRows,
  keyRange,
  storeHandoff,
  listHandoffs,
  deleteHandoff,
  storeAnswer,
  readStoredAnswer,
  recordAnswerLoss,
  deleteExpiredAnswers,
  sequencePrefix,
  sequenceKey,
}

export type { Transaction, CellPage, Handoff, ListingPlace, AnswerKey }

// Room-DO `transactionSync` makes head exchanges and cell batches atomic under authority time.

import {
  CELL_PAGE_SIZE,
  type CellCounter,
  type CellMutation,
  type CellsExchange,
  type CellsExchangeResult,
  type HeadExpectation,
  type HeadNext,
  type CellSelection,
  type CellsBeside,
  type CellsRead,
  type ExpiringCell,
  type ExpiringCellsRead,
  type KeptCell,
  type StaleIncarnation,
  type DirectoryEntry,
} from '../backend/contract.js'
import {
  blobColumn,
  integerColumn,
  nullableIntegerColumn,
  nullableTextColumn,
  textColumn,
  type LeaseOrder,
  type SequenceBlocks,
  type SqlRow,
  type SqlStore,
} from 'telefunc/__internal'
import {
  countCell,
  encodeCellCounter,
  hasLapsed,
  type HeldCell,
  headExpectationHolds,
  isOpenIncarnation,
  materializeHead,
  type StoredHead,
} from '../backend/semantics.js'
import { assert } from '../utils/assert.js'

/** A head exchange's result, with the stored head: the authority hands out its public view. */
type HeadExchangeOutcome =
  | { kind: 'committed'; head: StoredHead }
  | {
      kind: 'conflict'
      current: StoredHead | null
    }

/** A write's SQLite transaction, the sequences it takes numbers of, and what it undoes in
 *  memory where it throws. */
type Transaction = { sql: SqlStore; sequences: SequenceBlocks; undo: (() => void)[] }
type CellsExchangeOutcome = CellsExchangeResult | { kind: 'extended' }

function initSchema(sql: SqlStore): void {
  sql.exec(`
    CREATE TABLE IF NOT EXISTS head
      (id INTEGER PRIMARY KEY CHECK (id = 1), rev TEXT NOT NULL, inc TEXT, state TEXT NOT NULL, config BLOB NOT NULL,
       lease_id TEXT, lease_until INTEGER, expires_at INTEGER);
    CREATE TABLE IF NOT EXISTS gen (inc TEXT PRIMARY KEY) WITHOUT ROWID;
    CREATE TABLE IF NOT EXISTS cell
      (inc TEXT NOT NULL, key TEXT NOT NULL, bytes BLOB NOT NULL, version INTEGER NOT NULL,
       lapse_ms INTEGER, lapses_at INTEGER,
       PRIMARY KEY (inc, key));
    CREATE TABLE IF NOT EXISTS expiring_cell
      (inc TEXT NOT NULL, key TEXT NOT NULL, bytes BLOB NOT NULL, expires_at INTEGER NOT NULL, PRIMARY KEY (inc, key));
    CREATE INDEX IF NOT EXISTS expiring_cell_expires_at ON expiring_cell(expires_at);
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

/** Whether this authority still stores `inc`. */
function hasIncarnation(sql: SqlStore, inc: string): boolean {
  return sql.exec('SELECT 1 FROM gen WHERE inc = ?', inc).toArray().length > 0
}

/** When the alarm's sweep next has work: `now` while an orphaned incarnation waits, else
 *  the first lapse of a head, a close lease, an expiring cell or a stored answer, or the
 *  listing's next send. */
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
  let next: number | null = null
  for (const column of Object.keys(deadlines)) {
    const deadline = nullableIntegerColumn(deadlines, column)
    if (deadline !== null && (next === null || deadline < next)) next = deadline
  }
  return next
}

/** Called inside `transactionSync`; a lost race returns the current head. */
function compareExchangeHead(
  tx: Transaction,
  { expected, next, now }: { expected: HeadExpectation; next: HeadNext; now: number },
): HeadExchangeOutcome {
  const current = readLiveHead(tx.sql, now)
  if (!headExpectationHolds(expected, current, now)) return { kind: 'conflict', current }
  return { kind: 'committed', head: storeHead(tx, { next, now }) }
}

function storeHead(tx: Transaction, { next, now }: { next: HeadNext; now: number }): StoredHead {
  const { sql } = tx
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
    sql.exec('INSERT OR IGNORE INTO gen (inc) VALUES (?)', head.currentInc)
    if (next.counts !== undefined) {
      const exchange = { expect: [], mutations: [], counts: next.counts }
      const counted = compareExchangeCells(tx, { inc: head.currentInc, exchange, now })
      assert(counted.kind === 'committed') // the head just stored names it
    }
  }
  return head
}

/** `lapsesAt`: the authority time a cell written with `lapsesInMs` lapses at, stored so a
 *  later run refuses the commits this one would. */
type CellRow = {
  key: string
  bytes: ArrayBuffer
  version: number
  lapseMs: number | null
  lapsesAt: number | null
}

const CELL_COLUMNS = 'key, bytes, version, lapse_ms, lapses_at'

function cellRecord(row: SqlRow): CellRow {
  return {
    key: textColumn(row, 'key'),
    bytes: blobColumn(row, 'bytes'),
    version: integerColumn(row, 'version'),
    lapseMs: nullableIntegerColumn(row, 'lapse_ms'),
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
    cells: new Map(),
    versions: new Map(),
    now,
    lapsed: new Set(),
  }
  for (const row of rows) {
    page.cells.set(row.key, new Uint8Array(row.bytes))
    page.versions.set(row.key, String(row.version))
    if (rowLapsed(row, now)) page.lapsed.add(row.key)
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
function heldCell(
  sql: SqlStore,
  inc: string,
  key: string,
  now: number,
): (HeldCell & { lapsesAt: number | null }) | undefined {
  const row = cellRow(sql, inc, key)
  if (row === undefined) return undefined
  return { bytes: new Uint8Array(row.bytes), lapsed: rowLapsed(row, now), lapsesAt: row.lapsesAt }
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
  return storedCells(sql, inc, sel, now)
}

/** The selected cells of `inc`, which the head names. */
function storedCells(
  sql: SqlStore,
  inc: string,
  sel: CellSelection,
  now: number,
): Extract<CellsRead, { kind: 'read' }> {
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

function cellVersion(sql: SqlStore, inc: string, key: string): string | null {
  const row = sql.exec('SELECT version FROM cell WHERE inc = ? AND key = ?', inc, key).toArray()[0]
  if (row === undefined) return null
  return String(integerColumn(row, 'version'))
}

/** A cell's write at `version`: `mutation.bytes` null deletes it. */
type CellWrite = { inc: string; mutation: CellMutation; version: number; now: number }

function writeCell(sql: SqlStore, { inc, mutation, version, now }: CellWrite): void {
  const { key, bytes, lapsesInMs } = mutation
  if (bytes === null) {
    sql.exec('DELETE FROM cell WHERE inc = ? AND key = ?', inc, key)
    return
  }
  let lapsesAt: number | null = null
  if (lapsesInMs !== undefined) lapsesAt = now + lapsesInMs
  sql.exec(
    'INSERT INTO cell (inc, key, bytes, version, lapse_ms, lapses_at) VALUES (?, ?, ?, ?, ?, ?) ' +
      'ON CONFLICT (inc, key) DO UPDATE SET bytes = excluded.bytes, version = excluded.version, ' +
      'lapse_ms = excluded.lapse_ms, lapses_at = excluded.lapses_at',
    inc,
    key,
    bytes,
    version,
    lapsesInMs ?? null,
    lapsesAt,
  )
}

/** Writes the lapse of the cell a server keeps, while it holds its bytes; `'gone'` where
 *  it doesn't, `'revived'` where it had lapsed. */
function keepCell(sql: SqlStore, inc: string, cell: KeptCell, now: number): 'gone' | 'extended' | 'revived' {
  const { key, bytes, lapsesInMs } = cell
  const row = cellRow(sql, inc, key)
  if (row === undefined || !holdsBytes(row, bytes)) return 'gone'
  sql.exec('UPDATE cell SET lapses_at = ? WHERE inc = ? AND key = ?', now + lapsesInMs, inc, key)
  if (rowLapsed(row, now)) return 'revived'
  return 'extended'
}

function holdsBytes(row: CellRow, bytes: Uint8Array): boolean {
  const stored = new Uint8Array(row.bytes)
  return stored.length === bytes.length && stored.every((byte, index) => byte === bytes[index])
}

function extendLapse(sql: SqlStore, inc: string, mutation: CellMutation, now: number): boolean {
  const { key, bytes, lapsesInMs } = mutation
  if (bytes === null || lapsesInMs === undefined) return false
  const row = cellRow(sql, inc, key)
  if (row === undefined || row.lapseMs !== lapsesInMs || rowLapsed(row, now)) return false
  if (!holdsBytes(row, bytes)) return false
  sql.exec('UPDATE cell SET lapses_at = ? WHERE inc = ? AND key = ?', now + lapsesInMs, inc, key)
  return true
}

/** Deletes the incarnation's cells under `prefix`. */
function dropCellPrefix(sql: SqlStore, inc: string, prefix: string): void {
  const range = keyRange('key', prefix)
  sql.exec(`DELETE FROM cell WHERE inc = ? AND ${range.where}`, inc, ...range.args)
}

/** Cell writes are all-or-nothing while every expected cell is at its version, and
 *  require an open head. */
function compareExchangeCells(
  { sql, sequences, undo }: Transaction,
  { inc, exchange, now }: { inc: string; exchange: CellsExchange; now: number },
): CellsExchangeOutcome {
  const head = readLiveHead(sql, now)
  if (!isOpenIncarnation(head, inc)) return { kind: 'stale-incarnation' }
  const moved = exchange.expect.some(({ key, version }) => cellVersion(sql, inc, key) !== version)
  if (moved) return { kind: 'conflict' }
  // The exchange's writes share one version, taken by the first of them.
  let version: number | undefined
  const write = (mutation: CellMutation) => {
    version ??= sequences.next(sequenceKey(inc, 'ver'), now, { undo }).seq
    writeCell(sql, { inc, mutation, version, now })
  }
  for (const mutation of exchange.mutations) {
    if (!extendLapse(sql, inc, mutation, now)) write(mutation)
  }
  if (version === undefined && exchange.counts === undefined) return { kind: 'extended' }
  const counters = new Map<string, CellCounter>()
  for (const count of exchange.counts ?? []) {
    const current = cellRow(sql, inc, count.key)
    const counted = countCell(current && new Uint8Array(current.bytes), count, now)
    if (counted === null) continue
    if (counted.written) write({ key: count.key, bytes: encodeCellCounter(counted.counter) })
    counters.set(count.key, counted.counter)
  }
  return { kind: 'committed', counters }
}

function dropIncarnationRows(sql: SqlStore, inc: string): void {
  for (const table of ['cell', 'expiring_cell', 'rt_manifest', 'rt_chunk', 'gen', 'handoff']) {
    sql.exec(`DELETE FROM ${table} WHERE inc = ?`, inc)
  }
}

/** The keys of an incarnation's sequences start with it: its lanes' orders, and its
 *  cells' versions under `ver`. */
function sequencePrefix(inc: string): string {
  return JSON.stringify(inc) + ':'
}

function sequenceKey(inc: string, laneKey: string): string {
  return sequencePrefix(inc) + laneKey + ':'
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
