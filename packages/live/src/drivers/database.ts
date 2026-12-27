export { liveDatabaseOf, databaseAt, liveDatabaseAt, isClientOf, driver }
export type { Driver }

import { LiveDatabase, type LiveOptions } from '../engine/liveDatabase.js'
import { assertUsage } from '../util/assert.js'
import { processWide } from '../util/processWide.js'
import type { Engine } from '../engine/engine.js'

type Known = { live: LiveDatabase; options: LiveOptions }

/** A client one kind of driver takes: its engine, how to capture its statements, and what it connects to and how its
 *  sessions start (`targets`), unless it is a database of its own. */
type Driven = { engine: Engine; capture(live: LiveDatabase): void; target(): string | undefined }

/** One kind of client: `is` tells it apart from the kinds before it. */
type Driver = (client: object) => Driven | undefined

function driver<C extends object>({
  is,
  capture,
  engine,
  target,
}: {
  is: (client: object) => client is C
  capture: (client: C, live: LiveDatabase) => void
  engine: Engine
  target?: (client: C) => string | undefined
}): Driver {
  return (client) =>
    is(client) ? { engine, capture: (live) => capture(client, live), target: () => target?.(client) } : undefined
}

/** By client: a client one copy of this package wraps is captured once, whichever copies wrap it. */
const databases = processWide('databases', () => new WeakMap<object, Known>())
/** By what a client connects to: a Postgres client joins the live database of the clients before it that start alike
 *  (a pool per request, as a Worker needs), its role and `search_path` being its own from the start, so a client
 *  starting otherwise has a live database of its own; a node:sqlite connection, the live database of its file. */
const targets = processWide('databaseTargets', () => new Map<string, Known>())

/** The live database of `client`, one of the kinds `drivers` takes, which captures its statements from now on. Several
 *  ORMs over one pool share it, and so do the clients of one database whose sessions start alike. */
function liveDatabaseOf(client: object, drivers: Driver[], options: LiveOptions): LiveDatabase {
  const wrapped = databases.get(client)
  if (wrapped) return sameDatabase(wrapped, options)
  const driven = drivenOf(client, drivers)
  assertUsage(driven, 'Pass a pg, postgres.js, PGlite, better-sqlite3, bun:sqlite, node:sqlite, libSQL or D1 client.')
  const database = databaseAt(driven.target(), driven.engine, options)
  driven.capture(database.live)
  databases.set(client, database)
  return database.live
}

/** The database at `target` (`Driver`), made unless known; one of its own without a target. */
function databaseAt(target: string | undefined, engine: Engine, options: LiveOptions): Known {
  const known = target === undefined ? undefined : targets.get(target)
  if (known) {
    sameDatabase(known, options)
    return known
  }
  const made = { live: new LiveDatabase(options, engine), options }
  if (target !== undefined) targets.set(target, made)
  return made
}

/** The live database at `target`, if one was made. */
function liveDatabaseAt(target: string): LiveDatabase | undefined {
  return targets.get(target)?.live
}

function sameDatabase(known: Known, options: LiveOptions): LiveDatabase {
  assertUsage(
    options.transport === undefined || options.transport === known.options.transport,
    'Pass the same `transport` to every live*() wrapper of one database.',
  )
  assertUsage(
    options.name === undefined || options.name === known.options.name,
    'Pass the same `name` to every live*() wrapper of one database.',
  )
  return known.live
}

function drivenOf(client: object, drivers: Driver[]): Driven | undefined {
  for (const tell of drivers) {
    const driven = tell(client)
    if (driven) return driven
  }
  return undefined
}

/** Whether one of `drivers` takes `value`. */
function isClientOf(value: unknown, drivers: Driver[]): value is object {
  return (typeof value === 'object' || typeof value === 'function') && value !== null && !!drivenOf(value, drivers)
}
