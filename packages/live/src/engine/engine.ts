export type { Engine }

import type { Catalog } from '../core/catalog.js'
import type { Change, Rows } from '../core/vocabulary.js'
import type { Plan } from './plan.js'

/** One kind of database: where its catalog comes from, and how its statements are planned. */
type Engine = {
  /** Runs the queries the catalog needs through `query`, on the connection about to be used. */
  loadCatalog(query: (text: string) => Promise<string>): Promise<Catalog>
  /** The same, on a driver that answers at once. */
  loadCatalogSync?(query: (text: string) => string): Catalog
  /** Each connection logs the rows its statements change (SQLite), once `setup` ran on it for the loaded catalog:
   *  `triggers` answers what a previous `setup` left there, `count` the connection's count of changes, which keys the
   *  log's rows, `read` the rows after a count, whose changes `changesOf` tells (`undefined` when the log may no longer
   *  hold some of them). */
  changeLog?: {
    triggers: string
    setup(catalog: Catalog, ours: string[]): string[]
    count: string
    read: string
    changesOf(rows: Rows, after: number, catalog: Catalog): Change[] | undefined
  }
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
