export { withLiveSelects }

import { readLive } from '../engine/liveQuery.js'

/** Adds `.live()` to the select chains of `db`, a Drizzle database: on Postgres or SQLite, its entry wrapped its
 *  client. */
function withLiveSelects(db: { select(fields: object): object }): void {
  // From the app's own copy of Drizzle (a package manager may install several): a select that is never run gives it.
  const builder = db.select({}) as { from(source: never): object }
  const select = Object.getPrototypeOf(builder.from({} as never))
  if (!('live' in select))
    Object.defineProperty(select, 'live', {
      value: function live(this: { execute(): Promise<unknown> }) {
        return readLive(() => this.execute(), 'liveDrizzle()')
      },
    })
}
