export { withLiveReads }
export type { LiveTables }

import {
  sql,
  type DatabaseConnection,
  type Executable,
  type Kysely,
  type QueryExecutor,
  type QueryResult,
  type SelectQueryBuilder,
  type Simplify,
  type Transaction,
} from 'kysely'
import { isReadRunning, type LiveResult } from '../../engine/liveQuery.js'
import { addLiveMethods } from '../addLiveMethods.js'

const WRAPPER = 'liveKysely()'

// Kysely's chain methods return `SelectQueryBuilder<…>` by name, with no type parameter to carry an extra member:
// merging into that interface is the one way `live()` stays on what every step returns. What every step does carry is
// the database's tables, `DB`: `liveKysely()` adds a mark to them, and only a builder that has it gets these overloads.

declare const LIVE_TABLES: unique symbol
/** The mark on the tables of a `Kysely` wrapped by `liveKysely()`. It exists in types only. */
type LiveTables = { readonly [LIVE_TABLES]: true }
type Wrapped<DB> = DB extends LiveTables ? unknown : never

type Options<Method extends 'execute' | 'executeTakeFirst' | 'executeTakeFirstOrThrow'> = Parameters<
  Executable<any>[Method]
>

declare module 'kysely' {
  interface SelectQueryBuilder<DB, TB extends keyof DB, O> {
    execute(this: Wrapped<DB>, ...options: Options<'execute'>): LiveResult<Promise<Simplify<O>[]>>
    executeTakeFirst(
      this: Wrapped<DB>,
      ...options: Options<'executeTakeFirst'>
    ): LiveResult<Promise<Simplify<O> | undefined>>
    executeTakeFirstOrThrow(
      this: Wrapped<DB>,
      ...options: Options<'executeTakeFirstOrThrow'>
    ): LiveResult<Promise<Simplify<O>>>
  }
  interface RawBuilder<O> {
    execute<DB extends LiveTables>(
      db: Kysely<DB> | Transaction<DB>,
      ...options: Options<'execute'>
    ): LiveResult<Promise<QueryResult<O>>>
  }
}

/** Gives what the reads of `db` return `live()`: on Postgres or SQLite, its entry wrapped its pool. */
function withLiveReads<DB>(db: Kysely<DB>): Kysely<DB & LiveTables> {
  // Their classes aren't exported: a query that is never run gives its prototype.
  const select = Object.getPrototypeOf((db as { selectFrom(table: string): object }).selectFrom('_'))
  if (addLiveMethods(select, WRAPPER, ['execute', 'executeTakeFirst', 'executeTakeFirstOrThrow']))
    letLiveComeFirst(Object.getPrototypeOf(db.getExecutor()))
  addLiveMethods(Object.getPrototypeOf(sql``), WRAPPER, ['execute'])
  return db as Kysely<DB & LiveTables>
}

/** In a transaction, Kysely gives a read its connection at once: on a driver that answers at once, it would be sent
 *  before `.live()` behind it is called. It takes its turn on the connection now, and is sent once the code calling it
 *  ended. */
function letLiveComeFirst(executor: QueryExecutor): void {
  const { provideConnection } = executor
  executor.provideConnection = function (consumer, options) {
    if (!isReadRunning()) return provideConnection.call(this, consumer, options) as ReturnType<typeof consumer>
    // `then(consumer)` adds no line of ours to a failed read's stack trace.
    const inTurn = (connection: DatabaseConnection) => Promise.resolve(connection).then(consumer)
    return provideConnection.call(this, inTurn, options) as ReturnType<typeof consumer>
  }
}
