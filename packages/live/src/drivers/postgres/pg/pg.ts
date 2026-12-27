export { isPgPool, isCursor, isSubmittable, queryConfigOf, AS_TEXT, RESERVATION }
export type {
  PgClient,
  PgPool,
  PgQueryConfig,
  PgResult,
  PgResultClass,
  PgQueryClass,
  PgCallback,
  CheckedOut,
  Submittable,
  Cursor,
  CursorMethods,
}

// The parts of `pg` (node-postgres) used here, so that `pg` stays the app's dependency.

import type { Reservation } from '../../../engine/liveReads.js'

/** On a query config `pool.query()` passes to the client it gets: the read it reserved. */
const RESERVATION = Symbol('reservation')
/** Type parsers that keep each value's text: a shared read's callers each parse it their own way. */
const AS_TEXT = { getTypeParser: () => (text: string) => text }

type PgQueryConfig = {
  text: string
  values?: unknown[]
  name?: string
  rowMode?: 'array'
  callback?: PgCallback
  [RESERVATION]?: Reservation
  [key: string]: unknown
}
type PgResult = { rows: unknown[]; fields: { name: string }[]; command?: string; [key: string]: unknown }
/** `pg`'s `Result` class: it parses a row's text values with the type parsers it was given. */
type PgResultClass = new (
  rowMode: 'array' | undefined,
  types: unknown,
) => PgResult & { addFields(fields: unknown[]): void; parseRow(row: unknown[]): unknown; addRow(row: unknown): void }
/** `pg`'s class of the queries a client submits: a `row` event for each row, and `callback` once it ended. */
type PgQueryClass = new (
  config: PgQueryConfig,
  callback: (err: Error | null, result: PgResult) => void,
) => { on(event: 'row', listener: (row: unknown, result: PgResult) => void): unknown }
type PgCallback = (err: Error | null, result?: PgResult | PgResult[]) => void
type PgClient = {
  constructor: Function & { Query?: PgQueryClass }
  /** `pg.native`'s connection, which has every row of a result before it gives any. */
  native?: unknown
  query: (...args: any[]) => any
  /** `end`: its connection closed. */
  on?(event: 'end', listener: () => void): unknown
  /** Where it connects, as `pg` resolved its configuration: the connection string, else its options, `PG*` variables,
   *  defaults. */
  connectionParameters?: { host: string; port: number }
  /** What it starts its session with: user, database, `options` (`-c role=…`), application name, timeouts. A client of
   *  `pg.native` leaves it to libpq. */
  getStartupConf?: () => Record<string, string>
}
/** A client checked out of a `pg.Pool`, until it calls `release()`. */
type CheckedOut = PgClient & { release: (err?: Error | boolean) => void }
type PgPool = {
  /** `acquire`: a client is about to be given to a caller, after `connect` when it's new. */
  on(event: 'connect' | 'acquire', listener: (client: PgClient) => void): unknown
  prependListener?(event: 'connect', listener: (client: PgClient) => void): unknown
  connect: (callback?: (...args: any[]) => void) => any
  query: (...args: any[]) => any
  totalCount: number
  idleCount: number
  /** The class of the clients it opens, given `options`. */
  Client?: { new (options: unknown): PgClient; prototype: PgClient }
  /** `onConnect`: the app's setup of each client it opens, before the `connect` event. */
  options?: { onConnect?(client: PgClient): unknown }
}
/** A `pg-cursor` (Prisma reads and writes through one), or another object `pg` submits. */
type Submittable = {
  submit: (connection: unknown) => void
  text: string
  values?: unknown[]
  name?: string
  /** Its result as `pg` fills it, row by row: `pg` parses each row by its fields. */
  _result?: { fields: { name: string }[] }
  handleError?: (err: Error, connection?: unknown) => void
  handleReadyForQuery?: (connection: unknown) => void
} & Partial<CursorMethods>
type Cursor = Submittable & CursorMethods
type CursorMethods = {
  /** Without `callback`, returns a promise of the rows. */
  read: (count: number, callback?: CursorCallback) => unknown
  close: (callback?: (err?: Error) => void) => unknown
  /** Emits `row` with each row and the result, and `end` with the result (`pg-cursor` is an `EventEmitter`). */
  emit: (event: string | symbol, ...args: unknown[]) => boolean
  /** Its statement ran to its end: every row it returns was received. */
  handleCommandComplete: (message: unknown) => void
}
type CursorCallback = (err: Error | null, rows: unknown[], result: unknown) => void

/** The fields `pg` reads from a query config. */
const CONFIG_FIELDS = [
  'text',
  'values',
  'name',
  'types',
  'rowMode',
  'rows',
  'binary',
  'portal',
  'queryMode',
  'query_timeout',
  'callback',
]

/** What the first argument of `query()` asks for, a text or a config, as an object of our own. */
function queryConfigOf(config: unknown): PgQueryConfig {
  if (typeof config === 'string') return { text: config }
  const given = config as PgQueryConfig
  const own = { ...given }
  // A spread leaves out what a class has as a getter, as the statements of `sql-template-strings` have their `text`.
  for (const field of CONFIG_FIELDS) if (field in given) own[field] = given[field]
  return own
}

function isPgPool(database: PgPool | PgClient): database is PgPool {
  return 'totalCount' in database
}

function isSubmittable(value: unknown): value is Submittable {
  return typeof value === 'object' && value !== null && typeof (value as Submittable).submit === 'function'
}

function isCursor(submittable: Submittable): submittable is Cursor {
  const { read, close, emit, handleCommandComplete } = submittable
  return [read, close, emit, handleCommandComplete].every((method) => typeof method === 'function')
}
