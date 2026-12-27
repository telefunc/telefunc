export { withLiveReads }
export type { LiveTables }

import { sql, type Kysely, type RawBuilder, type SelectQueryBuilder, type Simplify, type Transaction } from 'kysely'
import type { Live } from '../../live/live.js'
import { readLive } from '../../engine/liveQuery.js'
import { addLiveMethods } from '../addLiveMethods.js'

const WRAPPER = 'liveKysely()'

// Kysely's chain methods return `SelectQueryBuilder<…>` by name, with no type parameter to carry an extra member:
// merging `live` into that interface is the one way it stays on every step. What every step does carry is the
// database's tables, `DB`: `liveKysely()` adds a mark to them, and `live()` type-checks only on a builder that has it.

declare const LIVE_TABLES: unique symbol
/** The mark on the tables of a `Kysely` wrapped by `liveKysely()`. It exists in types only. */
type LiveTables = { readonly [LIVE_TABLES]: true }
type Wrapped<DB> = DB extends LiveTables
  ? unknown
  : 'live() needs a Kysely wrapped by liveKysely(): liveKysely(db, pool)'

type Options<Method extends 'execute' | 'executeTakeFirst' | 'executeTakeFirstOrThrow'> = Parameters<
  SelectQueryBuilder<any, any, any>[Method]
>
/** `query.live()`, and the other methods running a query with `live` in front: `query.live.executeTakeFirst()`. */
interface LiveSelect<DB, Row> {
  /** Runs the query like `execute()` does, and also makes its result live: the client fetches it again when a
   *  committed write changes what it read. */
  (this: Wrapped<DB>, ...options: Options<'execute'>): Promise<Live<Row[]>>
  /** The first row, as `executeTakeFirst()` gives it, live. */
  executeTakeFirst(this: Wrapped<DB>, ...options: Options<'executeTakeFirst'>): Promise<Live<Row | undefined>>
  /** The first row, as `executeTakeFirstOrThrow()` gives it, live. */
  executeTakeFirstOrThrow(this: Wrapped<DB>, ...options: Options<'executeTakeFirstOrThrow'>): Promise<Live<Row>>
}

declare module 'kysely' {
  interface SelectQueryBuilder<DB, TB extends keyof DB, O> {
    readonly live: LiveSelect<DB, Simplify<O>>
  }
  interface RawBuilder<O> {
    /** Runs the query on `db` like `execute(db)` does, and also makes its rows live: the client fetches them again when
     *  a committed write changes what it read. */
    live<DB extends LiveTables>(db: Kysely<DB> | Transaction<DB>): Promise<Live<O[]>>
  }
}

/** Gives the reads of `db` `live`: on Postgres or SQLite, its entry wrapped its pool. */
function withLiveReads<DB>(db: Kysely<DB>): Kysely<DB & LiveTables> {
  // Their classes aren't exported: a query that is never run gives its prototype.
  const select = Object.getPrototypeOf((db as { selectFrom(table: string): object }).selectFrom('_'))
  addLiveMethods(select, WRAPPER, ['executeTakeFirst', 'executeTakeFirstOrThrow'], 'execute')
  const raw = Object.getPrototypeOf(sql``)
  if (!('live' in raw))
    Object.defineProperty(raw, 'live', {
      value: function live(this: RawBuilder<unknown>, db: Kysely<unknown>) {
        return readLive(async () => (await this.execute(db)).rows, WRAPPER)
      },
    })
  return db as Kysely<DB & LiveTables>
}
