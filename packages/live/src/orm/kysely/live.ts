export { addLiveReads }
export type { Live } from '../../live/live.js'
export type { LiveResult }

import {
  sql,
  type DatabaseConnection,
  type DeleteQueryBuilder,
  type Kysely,
  type QueryExecutor,
  type QueryExecutorProvider,
  type QueryResult,
  type Simplify,
} from 'kysely'
import { isReadRunning, type LiveResult } from '../../engine/liveQuery.js'
import { addLiveMethods } from '../addLiveMethods.js'

const WRAPPER = 'liveKysely()'

/** The options of a query's `Method`, none before Kysely 0.29: every kind of query takes the same. */
type Options<Method extends 'execute' | 'executeTakeFirst' | 'executeTakeFirstOrThrow'> = Parameters<
  DeleteQueryBuilder<any, any, any>[Method]
>

// Kysely's chain methods return `SelectQueryBuilder<…>` by name, with no type parameter to carry an extra member:
// merging into that interface is the one way `live()` stays on what every step returns. So the reads of a database that
// `liveKysely()` didn't wrap have it in their types too, and calling it there is a usage error.
declare module 'kysely' {
  interface SelectQueryBuilder<DB, TB extends keyof DB, O> {
    execute(...options: Options<'execute'>): LiveResult<Promise<Simplify<O>[]>>
    executeTakeFirst(...options: Options<'executeTakeFirst'>): LiveResult<Promise<Simplify<O> | undefined>>
    executeTakeFirstOrThrow(...options: Options<'executeTakeFirstOrThrow'>): LiveResult<Promise<Simplify<O>>>
  }
  interface RawBuilder<O> {
    execute(db: QueryExecutorProvider, ...options: Options<'execute'>): LiveResult<Promise<QueryResult<O>>>
  }
}

/** Gives what the reads of `db` return `live()`: on Postgres or SQLite, its entry wrapped its pool. */
function addLiveReads(db: Kysely<any>): void {
  // Their classes aren't exported: a query that is never run gives its prototype.
  const select = Object.getPrototypeOf((db as { selectFrom(table: string): object }).selectFrom('_'))
  if (addLiveMethods(select, WRAPPER, ['execute', 'executeTakeFirst', 'executeTakeFirstOrThrow']))
    letLiveComeFirst(Object.getPrototypeOf(db.getExecutor()))
  addLiveMethods(Object.getPrototypeOf(sql``), WRAPPER, ['execute'])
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
