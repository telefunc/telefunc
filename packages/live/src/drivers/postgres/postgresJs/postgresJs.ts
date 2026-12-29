export { isPostgresJs, handlerOf }
export type { Built, PostgresJs, PostgresJsClient, Reserved, Scope, ScopeCallback, Result, Query }

// The parts of postgres.js used here, so that `postgres` stays the app's dependency.
type PostgresJs = {
  /** A helper: on postgres.js 3, it builds its part of a text, which comes after `before`. */
  (rows: unknown[]): { build(before: string, values: unknown[], oids: number[], options: object): string }
  /** A value sent as one of type `oid`. */
  typed(value: unknown, oid: number | undefined): unknown
  unsafe(text: string, args?: unknown[]): Query
  file(...args: unknown[]): Query
  begin(...args: unknown[]): Promise<unknown>
  reserve(): Promise<PostgresJs & { release(): void }>
  end(options?: { timeout?: number | null }): Promise<void>
  /** As postgres.js resolved them: the connection string, else its options, `PG*` variables, defaults. `connection`:
   *  the settings its sessions start with besides user and database (`search_path`, `application_name`, …). */
  options: {
    max: number
    user: string | (() => unknown)
    host: string[]
    port: number[]
    database: string | null
    connection: Record<string, unknown>
    transform: {
      column: { from?: (name: string) => string }
      value: { from?: FromValue }
      row: { from?: (row: unknown) => unknown }
    }
    /** postgres.js 3: whether its first connection fetches the types of arrays, into `typeArrayMap`. */
    fetch_types?: boolean
    shared?: { typeArrayMap: object }
    /** Called when one of its connections closed, before another one opens in its place. */
    onclose?: (connection: number, error: Error) => void
  }
}

type FromValue = (value: unknown, column: { name: string }) => unknown

/** A postgres.js `sql` as the app types it: postgres.js's own types leave out the parts of a query used here. */
type PostgresJsClient = {
  unsafe(text: string): PromiseLike<unknown>
  begin(...args: any[]): Promise<unknown>
  reserve(): Promise<unknown>
  options: Omit<PostgresJs['options'], 'transform'>
}

/** A connection `reserve()` took from the pool. */
type Reserved = Awaited<ReturnType<PostgresJs['reserve']>>

/** A scope `begin()` and `savepoint()` give their callback: statements on the transaction's connection. `begin()`, on
 *  postgres.js 4, is a savepoint. */
type Scope = PostgresJs & Record<'savepoint' | 'begin', (...args: unknown[]) => Promise<unknown>>

type Result = unknown[] & { columns?: { name: string }[] | null; command?: string; count?: number | null }

/** The text of a query, the values of its parameters, and their types. */
type Built = { text: string; values: unknown[]; oids: number[] }

/** postgres.js runs a query when it is first awaited: `handle()` sends it through `handler`, its connection's queue. */
type Query = Promise<Result> & {
  handler: ((query: Query) => void) & { options?: PostgresJs['options'] }
  strings: readonly string[]
  args: unknown[]
  tagged: boolean
  /** The text sent and its parameters, once built: on postgres.js 3, then on 4 (`null` before). */
  string?: string
  parameters?: unknown[]
  built?: Built | null
  /** postgres.js 4: `built`, which it sets first. */
  build?(): Built
  executed: boolean
  cancelled?: unknown
  isRaw?: boolean | 'values'
  cursorFn?: unknown
  forEachFn?: unknown
  onlyDescribe?: boolean
  streaming?: boolean
  /** postgres.js 4: the queries of a `sql.batch()`, `.transform(false)`, and `.parsers()`. */
  parts?: Query[]
  untransformed?: boolean
  ownParsers?: unknown
  /** `onexecute`: set on the `BEGIN` of `sql.begin()`, which gives its transaction the connection it runs on.
   *  `simple`: sent by the simple protocol, which takes several statements. */
  options: { onexecute?: unknown; simple?: boolean }
  /** Replaced by the capture while the statement runs. */
  resolve(result: Result | Result[]): void
  reject(err: Error): void
  handle(): Promise<void>
  /** postgres.js 4: calls `handler`, traced. */
  run?(): void
  cancel(): unknown
  raw(): Query
}

function isPostgresJs(database: object): database is PostgresJs {
  return typeof database === 'function' && 'unsafe' in database && 'begin' in database
}

type ScopeCallback = (scope: Scope) => unknown

function handlerOf(sql: PostgresJs): Query['handler'] {
  return sql.unsafe('').handler
}
