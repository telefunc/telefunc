export type { LiveSelect, LiveSqliteSelect, PostgresDrizzle, SqliteDrizzle, WithLiveReads, WithLiveSqliteReads }

import type {
  Assume,
  BuildQueryResult,
  ColumnsSelection,
  DBQueryConfig,
  DrizzleTypeError,
  KnownKeysOnly,
  SQL,
  SQLWrapper,
  Subquery,
  TableRelationalConfig,
  TablesRelationalConfig,
} from 'drizzle-orm'
import type {
  PgColumn,
  PgInsertBuilder,
  PgPreparedQuery,
  PgQueryResultHKT,
  PgQueryResultKind,
  PgSelectBase,
  PgSelectBuilder,
  PgSelectHKTBase,
  PgTable,
  PreparedQueryConfig,
  SelectedFields,
  TableLikeHasEmptySelection,
} from 'drizzle-orm/pg-core'
import type { PgRelationalQuery, RelationalQueryBuilder } from 'drizzle-orm/pg-core/query-builders/query'
import type { PgRaw } from 'drizzle-orm/pg-core/query-builders/raw'
import type { PgViewBase } from 'drizzle-orm/pg-core/view-base'
import type {
  SQLitePreparedQuery,
  SQLiteSelectBase,
  SQLiteSelectBuilder,
  SQLiteSelectHKTBase,
  SQLiteTable,
  SelectedFields as SqliteSelectedFields,
} from 'drizzle-orm/sqlite-core'
import type {
  RelationalQueryBuilder as SqliteRelationalQueryBuilder,
  SQLiteRelationalQueryKind,
} from 'drizzle-orm/sqlite-core/query-builders/query'
import type { SQLiteRaw } from 'drizzle-orm/sqlite-core/query-builders/raw'
import type { SQLiteViewBase } from 'drizzle-orm/sqlite-core/view-base'
import type {
  BuildSubquerySelection,
  GetSelectTableName,
  GetSelectTableSelection,
  JoinNullability,
  SelectMode,
  SelectResult,
} from 'drizzle-orm/query-builders/select.types'
import type { Live } from '../../live/live.js'

/** A query whose result is `T`. */
type LiveRead<T> = {
  /** Runs the query like `await` does, and also makes its result live: the client fetches it again when a committed
   *  write changes what it read. */
  live(): Promise<Live<T>>
}

/** A prepared query whose result is `T`. */
type LivePrepared<T> = {
  /** Runs the query like `execute()` does, and also makes its result live: the client fetches it again when a committed
   *  write changes what it read. */
  live(placeholderValues?: Record<string, unknown>): Promise<Live<T>>
}

type LiveCount<T> = T extends { $count(...args: infer Args): infer Count }
  ? { $count(...args: Args): Count & LiveRead<number> }
  : {}

// Drizzle builds each step of a select chain (`from`, `where`, joins, …) by applying the higher-kinded type in the
// builder's `_.hkt` to the step's generics. A chain started from a select of `liveDrizzle(db)` carries an HKT whose
// result is Drizzle's own `PgSelectBase` plus `live()`, so every step keeps `live()` and Drizzle still infers the rows.

/** A Drizzle database on Postgres: node-postgres, postgres.js or PGlite. */
type PostgresDrizzle = {
  select: (...args: any[]) => PgSelectBuilder<any>
  $count: (source: any) => object
  execute: (query: string) => object
  query: any
  $client: unknown
}

/** A Drizzle database on SQLite: better-sqlite3 or bun:sqlite (`Kind` `'sync'`), libSQL or D1 (`'async'`). */
type SqliteDrizzle<Kind extends 'sync' | 'async' = any, RunResult = any> = {
  select: (...args: any[]) => SQLiteSelectBuilder<any, Kind, RunResult>
  $count: (source: any) => object
  all: (query: string) => any
  query: any
  $client: unknown
}

/** A database, a transaction or a `with(…)`: with `.live()` at the end of every read it starts, its transactions' and
 *  its `with(…)`'s included. */
type WithLiveReads<T> = Omit<
  T,
  'select' | 'selectDistinct' | 'selectDistinctOn' | 'with' | 'transaction' | 'query' | '$count' | 'execute'
> &
  LiveSelectStarts &
  LiveCount<T> &
  (T extends { query: infer Queries } ? { query: LiveRelations<Queries> } : {}) &
  (T extends { insert(table: any): PgInsertBuilder<any, infer Result, any> } ? LiveExecute<Result> : {}) &
  (T extends { with(...queries: infer Queries): infer With }
    ? { with(...queries: Queries): WithLiveReads<With> }
    : {}) &
  (T extends { transaction(run: (tx: infer Tx) => Promise<any>, ...rest: infer Rest): Promise<any> }
    ? { transaction<R>(run: (tx: WithLiveReads<Tx>) => Promise<R>, ...rest: Rest): Promise<R> }
    : {})

type LiveExecute<Result extends PgQueryResultHKT> = {
  execute<TRow extends Record<string, unknown> = Record<string, unknown>>(
    query: SQLWrapper | string,
  ): PgRaw<PgQueryResultKind<Result, TRow>> & LiveRead<TRow[]>
}

/** `db.query`, by table; without a schema, Drizzle's own type error. */
type LiveRelations<Queries> = {
  [Table in keyof Queries]: Queries[Table] extends RelationalQueryBuilder<infer TSchema, infer TFields>
    ? LiveRelationalQueries<TSchema, TFields>
    : Queries[Table]
}

type LiveRelationalQueries<TSchema extends TablesRelationalConfig, TFields extends TableRelationalConfig> = {
  findMany<TConfig extends DBQueryConfig<'many', true, TSchema, TFields>>(
    config?: KnownKeysOnly<TConfig, DBQueryConfig<'many', true, TSchema, TFields>>,
  ): LiveRelationalQuery<BuildQueryResult<TSchema, TFields, TConfig>[]>
  findFirst<TConfig extends Omit<DBQueryConfig<'many', true, TSchema, TFields>, 'limit'>>(
    config?: KnownKeysOnly<TConfig, Omit<DBQueryConfig<'many', true, TSchema, TFields>, 'limit'>>,
  ): LiveRelationalQuery<BuildQueryResult<TSchema, TFields, TConfig> | undefined>
}

type LiveRelationalQuery<TResult> = Omit<PgRelationalQuery<TResult>, 'prepare'> &
  LiveRead<TResult> & {
    prepare(name: string): ReturnType<PgRelationalQuery<TResult>['prepare']> & LivePrepared<TResult>
  }

type LiveSelectStarts = {
  select(): LiveSelectBuilder<undefined>
  select<TSelection extends SelectedFields>(fields: TSelection): LiveSelectBuilder<TSelection>
  selectDistinct(): LiveSelectBuilder<undefined>
  selectDistinct<TSelection extends SelectedFields>(fields: TSelection): LiveSelectBuilder<TSelection>
  selectDistinctOn(on: (PgColumn | SQLWrapper)[]): LiveSelectBuilder<undefined>
  selectDistinctOn<TSelection extends SelectedFields>(
    on: (PgColumn | SQLWrapper)[],
    fields: TSelection,
  ): LiveSelectBuilder<TSelection>
}

type LiveSelectBuilder<TSelection extends SelectedFields | undefined> = {
  from<TFrom extends PgTable | Subquery | PgViewBase | SQL>(
    source: TableLikeHasEmptySelection<TFrom> extends true
      ? DrizzleTypeError<"Cannot reference a data-modifying statement subquery if it doesn't contain a `returning` clause">
      : TFrom,
  ): LiveSelect<
    GetSelectTableName<TFrom>,
    TSelection extends undefined ? GetSelectTableSelection<TFrom> : TSelection,
    TSelection extends undefined ? 'single' : 'partial'
  >
}

interface LiveSelectHKT extends PgSelectHKTBase {
  _type: LiveSelect<
    this['tableName'],
    Assume<this['selection'], ColumnsSelection>,
    this['selectMode'],
    Assume<this['nullabilityMap'], Record<string, JoinNullability>>,
    this['dynamic'],
    this['excludedMethods'],
    Assume<this['result'], any[]>,
    Assume<this['selectedFields'], ColumnsSelection>
  >
}

interface LiveSelect<
  TTableName extends string | undefined,
  TSelection extends ColumnsSelection,
  TSelectMode extends SelectMode,
  TNullabilityMap extends Record<string, JoinNullability> = TTableName extends string
    ? Record<TTableName, 'not-null'>
    : {},
  TDynamic extends boolean = false,
  TExcludedMethods extends string = never,
  TResult extends any[] = SelectResult<TSelection, TSelectMode, TNullabilityMap>[],
  TSelectedFields extends ColumnsSelection = BuildSubquerySelection<TSelection, TNullabilityMap>,
> extends PgSelectBase<
      TTableName,
      TSelection,
      TSelectMode,
      TNullabilityMap,
      TDynamic,
      TExcludedMethods,
      TResult,
      TSelectedFields
    >,
    LiveRead<TResult> {
  // Without Drizzle's own `hkt`: with both, TypeScript 6 and older find a chain "excessively deep".
  readonly _: Omit<
    PgSelectBase<
      TTableName,
      TSelection,
      TSelectMode,
      TNullabilityMap,
      TDynamic,
      TExcludedMethods,
      TResult,
      TSelectedFields
    >['_'],
    'hkt'
  > & { readonly hkt: LiveSelectHKT }
  prepare(name: string): PgPreparedQuery<PreparedQueryConfig & { execute: TResult }> & LivePrepared<TResult>
}

// ── SQLite: the same, on Drizzle's SQLite select, whose steps also carry the driver's result kind ──

/** What a SQLite driver's calls return: at once (better-sqlite3, bun:sqlite) or a promise (libSQL, D1). */
type Result<Kind extends 'sync' | 'async', T> = Kind extends 'sync' ? T : Promise<T>

type WithLiveSqliteReads<T, Kind extends 'sync' | 'async', RunResult> = Omit<
  T,
  'select' | 'selectDistinct' | 'with' | 'transaction' | 'query' | '$count' | LiveSqliteRaw<Kind>
> & {
  select(): LiveSqliteSelectBuilder<undefined, Kind, RunResult>
  select<TSelection extends SqliteSelectedFields>(
    fields: TSelection,
  ): LiveSqliteSelectBuilder<TSelection, Kind, RunResult>
  selectDistinct(): LiveSqliteSelectBuilder<undefined, Kind, RunResult>
  selectDistinct<TSelection extends SqliteSelectedFields>(
    fields: TSelection,
  ): LiveSqliteSelectBuilder<TSelection, Kind, RunResult>
} & LiveCount<T> &
  (T extends { query: infer Queries } ? { query: LiveSqliteRelations<Queries, Kind> } : {}) &
  (T extends { all: unknown } ? Pick<LiveSqliteRaws, LiveSqliteRaw<Kind>> : {}) &
  (T extends { with(...queries: infer Queries): infer With }
    ? { with(...queries: Queries): WithLiveSqliteReads<With, Kind, RunResult> }
    : {}) &
  (T extends { transaction(run: (tx: infer Tx) => any, ...rest: infer Rest): any }
    ? {
        transaction<R>(
          run: (tx: WithLiveSqliteReads<Tx, Kind, RunResult>) => Result<Kind, R>,
          ...rest: Rest
        ): Result<Kind, R>
      }
    : {})

/** The reads of raw SQL: on a sync driver, each returns its rows at once, which nothing can follow. */
type LiveSqliteRaw<Kind extends 'sync' | 'async'> = Kind extends 'sync' ? never : keyof LiveSqliteRaws
type LiveSqliteRaws = {
  all<T = unknown>(query: SQLWrapper | string): SQLiteRaw<T[]> & LiveRead<T[]>
  get<T = unknown>(query: SQLWrapper | string): SQLiteRaw<T> & LiveRead<T>
  values<T extends unknown[] = unknown[]>(query: SQLWrapper | string): SQLiteRaw<T[]> & LiveRead<T[]>
}

type LiveSqliteRelations<Queries, Kind extends 'sync' | 'async'> = {
  [Table in keyof Queries]: Queries[Table] extends SqliteRelationalQueryBuilder<any, any, infer TSchema, infer TFields>
    ? LiveSqliteRelationalQueries<Kind, TSchema, TFields>
    : Queries[Table]
}

type LiveSqliteRelationalQueries<
  Kind extends 'sync' | 'async',
  TSchema extends TablesRelationalConfig,
  TFields extends TableRelationalConfig,
> = {
  findMany<TConfig extends DBQueryConfig<'many', true, TSchema, TFields>>(
    config?: KnownKeysOnly<TConfig, DBQueryConfig<'many', true, TSchema, TFields>>,
  ): LiveSqliteRelationalQuery<Kind, BuildQueryResult<TSchema, TFields, TConfig>[]>
  findFirst<TConfig extends Omit<DBQueryConfig<'many', true, TSchema, TFields>, 'limit'>>(
    config?: KnownKeysOnly<TConfig, Omit<DBQueryConfig<'many', true, TSchema, TFields>, 'limit'>>,
  ): LiveSqliteRelationalQuery<Kind, BuildQueryResult<TSchema, TFields, TConfig> | undefined>
}

type LiveSqliteRelationalQuery<Kind extends 'sync' | 'async', TResult> = Omit<
  SQLiteRelationalQueryKind<Kind, TResult>,
  'prepare'
> &
  LiveRead<TResult> & {
    prepare(): ReturnType<SQLiteRelationalQueryKind<Kind, TResult>['prepare']> & LivePrepared<TResult>
  }

type LiveSqliteSelectBuilder<
  TSelection extends SqliteSelectedFields | undefined,
  Kind extends 'sync' | 'async',
  RunResult,
> = {
  from<TFrom extends SQLiteTable | Subquery | SQLiteViewBase | SQL>(
    source: TFrom,
  ): LiveSqliteSelect<
    GetSelectTableName<TFrom>,
    Kind,
    RunResult,
    TSelection extends undefined ? GetSelectTableSelection<TFrom> : TSelection,
    TSelection extends undefined ? 'single' : 'partial'
  >
}

interface LiveSqliteSelectHKT extends SQLiteSelectHKTBase {
  _type: LiveSqliteSelect<
    this['tableName'],
    this['resultType'],
    this['runResult'],
    Assume<this['selection'], ColumnsSelection>,
    this['selectMode'],
    Assume<this['nullabilityMap'], Record<string, JoinNullability>>,
    this['dynamic'],
    this['excludedMethods'],
    Assume<this['result'], any[]>,
    Assume<this['selectedFields'], ColumnsSelection>
  >
}

interface LiveSqliteSelect<
  TTableName extends string | undefined,
  Kind extends 'sync' | 'async',
  RunResult,
  TSelection extends ColumnsSelection,
  TSelectMode extends SelectMode,
  TNullabilityMap extends Record<string, JoinNullability> = TTableName extends string
    ? Record<TTableName, 'not-null'>
    : {},
  TDynamic extends boolean = false,
  TExcludedMethods extends string = never,
  TResult extends any[] = SelectResult<TSelection, TSelectMode, TNullabilityMap>[],
  TSelectedFields extends ColumnsSelection = BuildSubquerySelection<TSelection, TNullabilityMap>,
> extends SQLiteSelectBase<
      TTableName,
      Kind,
      RunResult,
      TSelection,
      TSelectMode,
      TNullabilityMap,
      TDynamic,
      TExcludedMethods,
      TResult,
      TSelectedFields
    >,
    LiveRead<TResult> {
  // Without Drizzle's own `hkt`, as above.
  readonly _: Omit<
    SQLiteSelectBase<
      TTableName,
      Kind,
      RunResult,
      TSelection,
      TSelectMode,
      TNullabilityMap,
      TDynamic,
      TExcludedMethods,
      TResult,
      TSelectedFields
    >['_'],
    'hkt'
  > & { readonly hkt: LiveSqliteSelectHKT }
  prepare(): SQLitePreparedQuery<{
    type: Kind
    run: RunResult
    all: TResult
    get: TResult[number] | undefined
    values: any[][]
    execute: TResult
  }> &
    LivePrepared<TResult>
}
