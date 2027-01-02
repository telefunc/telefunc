export { withLiveReads, addLive }

import { readLive } from '../../engine/liveQuery.js'

/** The parts of a Drizzle database used here. */
type Drizzle = {
  select(fields: object): object
  $count(source: object): object
  query: Record<string, { findMany(): object }>
}
type Preparable = { prepare(...args: unknown[]): Prepared }
type Prepared = { execute(placeholderValues?: Record<string, unknown>): Promise<unknown> }

const WRAPPER = 'liveDrizzle()'

/** Adds `.live()` to the selects, counts and relational queries of `db`, a Drizzle database whose client its entry
 *  wrapped. */
function withLiveReads(db: Drizzle): void {
  const builder = db.select({}) as { from(source: object): Preparable }
  const [relations] = Object.values(db.query) as { findMany(): Preparable }[]
  addLive(db.$count({}))
  addLiveToPrepared(builder.from({}))
  if (relations) addLiveToPrepared(relations.findMany())
}

// `then()` starts a query at once. `await` would start it a microtask later: after the synchronous transaction it's in.

/** Adds `.live()` to the class of `query`, one that is never run: from the app's own copy of Drizzle (a package manager
 *  may install several). `resultOf` gives its result from what awaiting it gives. */
function addLive(query: object, resultOf = (answer: unknown) => answer): void {
  const kind = Object.getPrototypeOf(query)
  if ('live' in kind) return
  Object.defineProperty(kind, 'live', {
    value: function live(this: Promise<unknown>) {
      return readLive(() => this.then(resultOf), WRAPPER)
    },
  })
}

/** `addLive()`, and to the queries `query`'s class prepares. */
function addLiveToPrepared(query: Preparable): void {
  const kind = Object.getPrototypeOf(query)
  if ('live' in kind) return
  addLive(query)
  const { prepare } = query
  Object.defineProperty(kind, 'prepare', {
    value: function (this: Preparable, ...args: unknown[]) {
      const prepared = prepare.apply(this, args)
      const live = (placeholderValues?: Record<string, unknown>) =>
        readLive(() => prepared.execute(placeholderValues).then(), WRAPPER)
      return Object.assign(prepared, { live })
    },
  })
}
