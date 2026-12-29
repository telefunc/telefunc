export type { ChangeLog, Engine, SyncConnection }

import type { Catalog } from '../core/catalog.js'
import type { Change, Rows } from '../core/vocabulary.js'
import type { Plan } from './plan.js'

/** A connection of a driver that answers at once, for statements of ours. */
type SyncConnection = {
  /** Prepares `text`, a query: each call runs it and returns its rows as arrays of text. */
  prepare(text: string): (values: unknown[]) => Rows
  /** The one value the query `text` returns (a count, or JSON), as text. */
  value(text: string): string
  exec(text: string): void
}

/** The rows a connection's statements changed, as the connection logs them. */
type ChangeLog = {
  /** Those logged since the last call; `undefined` when there are too many, or some may be missing. */
  read(): Change[] | undefined
  /** Empties the log of the rows read once they slow the writes. Called before a write of the app's: after it, SQLite's
   *  `changes()` would count ours. */
  clear(): void
  /** Whether another connection changed the schema since the log's catalog loaded: writes to the tables it changed may
   *  fail. */
  isOutdated(): boolean
  /** Ends the log, for the connection to change the schema: SQLite drops no column the log's triggers name. */
  close(): void
}

/** One kind of database: where its catalog comes from, and how its statements are planned. */
type Engine = {
  /** Runs the queries the catalog needs through `query`, on the connection about to be used. */
  loadCatalog(query: (text: string) => Promise<string>): Promise<Catalog>
  /** The same, on a driver that answers at once. */
  loadCatalogSync?(query: (text: string) => string): Catalog
  /** Makes `connection` log the rows its statements change (SQLite), for the tables of `catalog`; `undefined` when the
   *  schema changed since it loaded. */
  openChangeLog?(connection: SyncConnection, catalog: Catalog): ChangeLog | undefined
  /** `searchPath`: the `search_path` of the session sending `text`; `undefined` when unknown. */
  plan(text: string, catalog: Catalog, searchPath: readonly string[] | undefined): Plan
  /** The statements of text that may hold several, each its own text; `undefined` when the parser can't read it. */
  split?(text: string): string[] | undefined
  /** The database lives in this process alone (PGlite): no other process hears of its changes. */
  inProcess?: boolean
  /** Queries about a connection's session (Postgres): `access` the role it runs as and what that role sees, `role` the
   *  same unless the role is one of those whose access is known (a JSON array), and `locked` the tables its
   *  transaction locked, once `immediate` fired its deferred triggers. Without them (SQLite), every connection runs as
   *  the catalog's role, the catalog tells what it sees, and a change to tables the catalog can't name changes every
   *  table. */
  session?: { access: string; role: string; immediate: string; locked: string }
  /** A statement that fails inside a transaction makes it roll back (Postgres). On SQLite, the transaction goes on,
   *  and what the statement changed before failing may stay (`OR FAIL`, the statements before it in a text). */
  failureAbortsTransaction: boolean
}
