export { liveDrizzle }
export type { LiveDrizzle }

import { assertUsage } from '../util/assert.js'
import { isDatabaseClient, liveDatabaseOf } from '../drivers/database.js'
import type { DrizzleDatabase, LiveDrizzle } from './drizzle.types.js'
import type { LiveOptions } from '../engine/liveDatabase.js'
import { readLive } from '../engine/liveQuery.js'

/**
 * Lets a read of `db` end with `.live()`: the client fetches it again when a committed write changes what it read.
 * Writes, and reads without `.live()`, run as before.
 *
 * ```ts
 * export const db = liveDrizzle(drizzle({ client: pool }))
 * // in a telefunction
 * return db.select().from(todos).where(eq(todos.userId, userId)).live() // Promise<Live<Todo[]>>
 * ```
 */
function liveDrizzle<TDb extends DrizzleDatabase>(db: TDb, options: LiveOptions = {}): LiveDrizzle<TDb> {
  assertUsage(
    isDatabaseClient(db.$client),
    'liveDrizzle() takes a Drizzle database on node-postgres, postgres.js, PGlite, better-sqlite3, bun:sqlite, libSQL or D1, e.g. liveDrizzle(drizzle({ client: pool })).',
  )
  liveDatabaseOf(db.$client, options)
  // From the app's own copy of Drizzle (a package manager may install several): a select that is never run gives it.
  const builder = db.select({}) as { from(source: never): object }
  const select = Object.getPrototypeOf(builder.from({} as never))
  if (!('live' in select))
    Object.defineProperty(select, 'live', {
      value: function live(this: { execute(): Promise<unknown> }) {
        return readLive(() => this.execute(), 'liveDrizzle()')
      },
    })
  return db as unknown as LiveDrizzle<TDb>
}
