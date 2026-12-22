export { withLiveSelects }
export type { LiveTables }

import type { Kysely, Simplify } from 'kysely'
import type { Live } from '../live/live.js'
import { readLive } from '../engine/liveQuery.js'

// Kysely's chain methods return `SelectQueryBuilder<…>` by name, with no type parameter to carry an extra method:
// merging `live()` into that interface is the one way it stays on every step. What every step does carry is the
// database's tables, `DB`: `liveKysely()` adds a mark to them, and `live()` type-checks only on a builder that has it.

declare const LIVE_TABLES: unique symbol
/** The mark on the tables of a `Kysely` wrapped by `liveKysely()`. It exists in types only. */
type LiveTables = { readonly [LIVE_TABLES]: true }

declare module 'kysely' {
  interface SelectQueryBuilder<DB, TB extends keyof DB, O> {
    /** Runs the query like `execute()` does, and also makes its result live: the client fetches it again when a
     *  committed write changes what it read. */
    live(
      this: DB extends LiveTables ? unknown : 'live() needs a Kysely wrapped by liveKysely(): liveKysely(db, pool)',
    ): Promise<Live<Simplify<O>[]>>
  }
}

/** Adds `.live()` to the select chains of `db`: on Postgres or SQLite, its entry wrapped its pool. */
function withLiveSelects<DB>(db: Kysely<DB>): Kysely<DB & LiveTables> {
  // The class isn't exported: a builder that is never run gives its prototype.
  const builder = Object.getPrototypeOf((db as { selectFrom(table: string): object }).selectFrom('_'))
  if (!('live' in builder))
    Object.defineProperty(builder, 'live', {
      value: function live(this: { execute(): Promise<unknown> }) {
        return readLive(() => this.execute(), 'liveKysely()')
      },
    })
  return db as Kysely<DB & LiveTables>
}
