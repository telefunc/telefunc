// Mutation probes: each breaks one rule of @telefunc/live, and the oracle must then report misses.
//
//   PROBE=old-image ORM=drizzle DB=pg PG_PORT=<port> CHURN=1 node --expose-gc --import ./probes.ts oracle.ts
//
// Probes patch the package's built classes; their methods are private to TypeScript only.

import assert from 'node:assert'
import { AsyncResource } from 'node:async_hooks'
import { PGlite } from '@electric-sql/pglite'
import '../../packages/live/dist/live/live.js'
import { LiveDatabase } from '../../packages/live/dist/engine/liveDatabase.js'
import { ConnectionSession } from '../../packages/live/dist/engine/connection.js'
import { UNNAMED } from '../../packages/live/dist/core/vocabulary.js'
import { EVENT_TAG } from './orms/eventQuery.ts'
import Cursor from 'pg-cursor'
import { LiveRead } from '../../packages/live/dist/match/liveRead.js'
import { Operands } from '../../packages/live/dist/match/operands.js'
import { Router } from '../../packages/live/dist/match/router.js'
import { Tally } from '../../packages/live/dist/match/tally.js'
import { Refetcher } from '../../packages/live/dist/live/refetcher.js'
import { SharedReads, WatchedRead } from '../../packages/live/dist/engine/sharedReads.js'
import { staleSignals } from '../../packages/live/dist/live/staleSignals.js'

const live = LiveRead.prototype as any
const database = LiveDatabase.prototype as any
const tally = Tally.prototype as any
const sharedReads = SharedReads.prototype as any
const router = Router.prototype as any
const session = ConnectionSession.prototype as any

const probes: Record<string, () => void> = {
  /** A write's old image is ignored: an update counts as an insert of its new row, a delete as nothing. */
  'old-image'() {
    const affectsThrough = live.affectsThrough
    live.affectsThrough = function (alias: unknown, change: any) {
      if (change.kind === 'delete') return false
      if (change.kind === 'update') change = { table: change.table, kind: 'insert', new: change.new }
      return affectsThrough.call(this, alias, change)
    }
  },
  /** What an update's `SET` wrote is ignored: its new row is its old one. */
  'set-columns'() {
    const affectsThrough = live.affectsThrough
    live.affectsThrough = function (alias: unknown, change: any) {
      return affectsThrough.call(this, alias, change.kind === 'update' ? { ...change, new: change.old } : change)
    }
  },
  /** A row past the last row of a full page is taken as unable to enter it. */
  boundary() {
    live.sortsBefore = () => false
  },
  /** Changes arriving while the read runs are dropped instead of judged against its result. */
  fence() {
    const consider = live.consider
    live.consider = function (change: unknown) {
      if (this.pending) return
      consider.call(this, change)
    }
  },
  /** Text is compared in JavaScript under any collation. */
  collation() {
    loadedCatalog((catalog) => {
      for (const table of catalog.tables.values()) for (const column of table.columns) column.orderableText = true
    })
  },
  /** An update changes only the columns its `SET` list names, as if no trigger or generated column changed others: a
   *  key referenced `ON UPDATE CASCADE` among them. */
  'other-columns'() {
    loadedCatalog((catalog) => {
      for (const table of catalog.tables.values()) table.updateChangesOtherColumns = false
    })
  },
  /** Reads are told apart by their parameters' JSON, which writes `NaN` and the infinities as `null`. */
  'value-keys'() {
    const shareKey = database.shareKey
    database.shareKey = function (sql: { values: unknown[] }, session: unknown, rowForm: string) {
      return shareKey.call(this, { ...sql, values: JSON.parse(JSON.stringify(sql.values)) }, session, rowForm)
    }
  },
  /** An update reaches the reads filed under its new row's values only, not those of the row it changed. */
  'route-old'() {
    const readsReachedBy = router.readsReachedBy
    router.readsReachedBy = function (change: any) {
      return readsReachedBy.call(this, change.kind === 'update' ? { ...change, old: change.new } : change)
    }
  },
  /** A read that joins an identical one gets that read's rows themselves, rather than a copy. It bites through
   *  postgres.js (`DRIVER=postgres-js`) only: on `pg`, each read parses the text values it shares. */
  'row-copies'() {
    const lead = sharedReads.lead
    sharedReads.lead = function (...args: unknown[]) {
      const leading = lead.apply(this, args)
      return { ...leading, answered: (result: unknown) => leading.answered(result, (rows: unknown) => rows) }
    }
  },
  /** A read calling a volatile function shares a run with identical ones. */
  'volatile-sharing'() {
    const planOf = database.planOf
    database.planOf = function (...args: unknown[]) {
      const plan = planOf.apply(this, args)
      return plan.kind === 'read' ? { ...plan, shareable: true } : plan
    }
  },
  /** A cursor's `read()` given no callback returns nothing, rather than a promise of its rows. */
  'cursor-promise'() {
    // The capture sets each cursor's `read`: a setter on the prototype gets it.
    const original = Cursor.prototype.read
    Object.defineProperty(Cursor.prototype, 'read', {
      configurable: true,
      get() {
        return this.liveRead ?? original
      },
      set(read) {
        this.liveRead = (count: number, callback?: Function) => {
          if (callback) return read(count, callback)
          read(count, () => {})
        }
      },
    })
  },
  /** A write is widened by what the role that loaded the catalog sees, whatever role its connection took. */
  'role-privilege'() {
    session.role = function () {
      return this.owner.login()
    }
  },
  /** A statement that may switch to a role it doesn't name (`set_config()`) leaves the role as it was, as if Postgres
   *  had been asked and answered that one. */
  'role-unknown'() {
    const roleChanged = session.roleChanged
    session.roleChanged = function (change: any) {
      if (change.kind !== 'unknown') roleChanged.call(this, change)
    }
  },
  /** A write is widened on a table row level security filters for its role, as if it had a `RETURNING` of its own. */
  'row-security'() {
    // Only the decision sees the `RETURNING`: the write is sent returning to the app what it asked for.
    const planOf = database.planOf
    database.planOf = function (...args: unknown[]) {
      const plan = planOf.apply(this, args)
      return plan.kind === 'write' ? { ...plan, hadReturning: true, ownReturning: plan.hadReturning } : plan
    }
    const widenedWrite = database.widenedWrite
    database.widenedWrite = function (onSession: unknown, plan: any, ...rest: unknown[]) {
      return widenedWrite.call(this, onSession, { ...plan, hadReturning: plan.ownReturning }, ...rest)
    }
  },
  /** The widened `RETURNING` names the old row `old`, even where the statement renamed it (the oracle's `prev`). */
  'old-alias'() {
    const planOf = database.planOf
    database.planOf = function (...args: unknown[]) {
      const plan = planOf.apply(this, args)
      return plan.kind === 'write' ? { ...plan, text: plan.text.replaceAll('"prev".', 'old.') } : plan
    }
  },
  /** `COMMIT AND CHAIN` and `ROLLBACK AND CHAIN` end the transaction without starting the next: its writes are
   *  announced as they run. */
  chain() {
    const planOf = database.planOf
    database.planOf = function (...args: unknown[]) {
      const plan = planOf.apply(this, args)
      return plan.kind === 'transaction' ? { ...plan, chain: false } : plan
    }
  },
  /** A write, and what it fires, is judged by the volatility of the functions it calls: a `STABLE` function counts
   *  as computing a value. */
  'write-volatility'() {
    catalogRow((row) => {
      row.functions = row.functions.map(([name, writing, ...rest]: any[]) => [
        name,
        writing && row.volatileFunctions.includes(name),
        ...rest,
      ])
    })
  },
  /** A read is judged by the volatility of the functions it calls: what a `STABLE` function's callees write goes
   *  unannounced. */
  'read-language'() {
    loadedCatalog((catalog) => {
      for (const name of catalog.functionWrites.keys())
        if (!catalog.volatileFunctions.has(name)) catalog.functionWrites.set(name, new Set())
    })
  },
  /** A function's default arguments are taken to call nothing. */
  'default-calls'() {
    catalogRow((row) => {
      row.functions = row.functions.map(([name, writing, , ...rest]: any[]) => [name, writing, null, ...rest])
    })
  },
  /** A typed operand, a cast or a number, is compared with a column whatever its type, as if Postgres compared both
   *  as the column's type. */
  'operand-type'() {
    const operands = Operands.prototype as any
    const of = operands.of
    operands.of = function (node: any, comparison: any) {
      const constant = node.A_Const
      const typed = node.TypeCast || constant?.ival || constant?.fval || constant?.boolval
      return of.call(this, node, typed ? { ...comparison, as: undefined } : comparison)
    }
  },
  /** A `char(n)` value is matched against a pattern without its padding. */
  'char-padding'() {
    loadedCatalog((catalog) => {
      for (const table of catalog.tables.values()) for (const column of table.columns) delete column.charLength
    })
  },
  /** A foreign key is taken to reference its parent column's name in every table, not only in its parent. */
  'fk-target'() {
    loadedCatalog((catalog) => {
      const tables = [...catalog.tables.values()]
      // Each key once, whatever table it names: each database of a host gets its one catalog, this gave it the keys.
      for (const table of tables) {
        const keys = new Map(table.references.map((key: any) => [`${key.column}\0${key.parentColumn}`, key]))
        table.references = [...keys.values()].flatMap((key: any) =>
          tables.map((parent) => ({ ...key, parent: parent.id })),
        )
      }
    })
  },
  /** Foreign key cascades change nothing in the child tables. */
  cascade() {
    const changesOfWrite = database.changesOfWrite
    database.changesOfWrite = function (plan: any, ...rest: unknown[]) {
      return changesOfWrite.call(this, plan, ...rest).filter((c: any) => c.table === plan.table.id)
    }
  },
  /** An empty result's join seeds are taken as empty: the row of seeds its follow-up query sent is ignored. */
  seed() {
    const resultOf = live.resultOf
    live.resultOf = function (rows: unknown[], _seedRow: unknown) {
      const result = resultOf.call(this, rows, undefined)
      if (rows.length === 0) for (const hidden of result.seeds.keys()) result.seeds.set(hidden, new Set())
      return result
    }
  },
  /** A row leaving an `EXISTS` or a `DISTINCT` is never the last one. */
  counts() {
    for (const method of ['existsChanged', 'distinctChanged']) {
      const original = live[method]
      // The change's rows come last (`Matching`).
      live[method] = function (...args: unknown[]) {
        const matching = args.at(-1) as object
        return original.apply(this, [...args.slice(0, -1), { ...matching, old: undefined }])
      }
    }
  },
  /** A call waiting for a pool's connection runs its statements in the call of whoever freed one. */
  'pool-context'() {
    AsyncResource.bind = ((callback: unknown) => callback) as typeof AsyncResource.bind
  },
  /** A group the read returned is forgotten when the counts, taken after the read, no longer have it. */
  'tally-view'() {
    const of = (Tally as any).of
    ;(Tally as any).of = function (...args: unknown[]) {
      const counted = of.apply(this, args)
      for (const [key, group] of counted?.groups ?? []) if (group.counts.size === 0) counted.groups.delete(key)
      return counted
    }
  },
  /** A stale signal arriving while a refetch runs is dropped: the last change of a burst is never fetched. */
  coalesce() {
    const stale = (Refetcher.prototype as any).stale
    ;(Refetcher.prototype as any).stale = function (this: { running: boolean }) {
      if (!this.running) stale.call(this)
    }
  },
  /** A stale signal held back while the server is busy is never sent. */
  pace() {
    const signals = staleSignals as any
    const tick = signals.tick
    signals.tick = function (this: { waiting: unknown[] }) {
      this.waiting.length = 0
      tick.call(this)
    }
  },
  /** A read that joins an identical one running gets its result but isn't told when it goes stale. */
  join() {
    const watch = (WatchedRead.prototype as any).watch
    ;(WatchedRead.prototype as any).watch = function (
      this: { watchers: Set<unknown> },
      query: { add(r: unknown): void },
    ) {
      if (this.watchers.size === 0) return watch.call(this, query)
      query.add(this)
    }
  },
  /** An operand's value is the text the app sent, its casts dropped, rather than the value Postgres gave it. */
  'operand-text'() {
    const resolveWhenAnswered = database.resolveWhenAnswered
    database.resolveWhenAnswered = function (watched: any, rows: unknown, answers: any, key: unknown) {
      const { shape, params } = watched.read
      const asSent = answers.operands?.then((answered: any) => answered && [sentTexts(shape, params, answered[0])])
      return resolveWhenAnswered.call(this, watched, rows, { ...answers, operands: asSent }, key)
    }
  },
  /** Each copy of the package tracks `derived()`'s dependencies on its own: values one copy reads aren't seen by
   *  another copy's `derived()`. */
  tracking() {
    delete (globalThis as any)[Symbol.for('@telefunc/live')].tracking
  },
  /** A `NULL` list (`= ANY(NULL)`) is taken as an empty one: `ANY` is `FALSE` and `ALL` `TRUE`, where SQL gives `NULL`. */
  'null-list'() {
    const resolveWhenAnswered = database.resolveWhenAnswered
    database.resolveWhenAnswered = function (watched: any, rows: unknown, answers: any, key: unknown) {
      const { operands } = watched.read.shape
      const asEmpty = answers.operands?.then(
        (answered: any) =>
          answered && [
            answered[0].map((value: unknown, i: number) => (operands[i].list && value === null ? '[]' : value)),
          ],
      )
      return resolveWhenAnswered.call(this, watched, rows, { ...answers, operands: asEmpty }, key)
    }
  },
  /** Unqualified names keep resolving by the loading session's `search_path` after a session may have changed it. */
  'search-path'() {
    database.searchPathOf = function () {
      return this.catalog.defaultSearchPath
    }
  },
  /** A `SET LOCAL search_path` counts as leaving the `search_path` as it was. */
  'local-path'() {
    const planOf = database.planOf
    database.planOf = function (...args: unknown[]) {
      const plan = planOf.apply(this, args)
      if (plan.kind !== 'session' || plan.settings.scope !== 'local') return plan
      const { searchPath: _, ...settings } = plan.settings
      return { ...plan, settings }
    }
  },
  /** Deferred triggers fire after the transaction's locks are read: the tables they write go unannounced. */
  immediate() {
    queriesBeforeCommit((queries) => queries.filter((query) => !query.text.startsWith('SET CONSTRAINTS')))
  },
  locks: locksReadAsNone,
  /** No write marks its transaction as changing tables the catalog can't name: its locks go unread, and what a rule or
   *  a function of the app's wrote goes unannounced. */
  'unnamed-flag'() {
    const record = database.record
    database.record = function (onSession: unknown, changes: unknown[]) {
      return record.call(
        this,
        onSession,
        changes.filter((change) => change !== UNNAMED),
      )
    }
    // A statement outside a transaction runs in one of ours, which reads no locks either.
    locksReadAsNone()
  },
  /** PGlite's own statements while it starts are captured like the app's: they wait for the catalog, which waits for
   *  PGlite to have started. The run hangs. */
  startup() {
    Object.defineProperty(PGlite.prototype, 'ready', { get: () => false })
  },
  /** The write of an event-based `pg.Query` isn't announced. */
  'event-query'() {
    const statementFor = database.statementFor
    database.statementFor = function (connection: unknown, text: string, ...rest: unknown[]) {
      const statement = statementFor.call(this, connection, text, ...rest)
      return text === EVENT_TAG ? { ...statement, succeeded: () => [] } : statement
    }
  },
  /** Whether PGlite started is read as false when it's wrapped: an already started database's first query is then taken
   *  for one of its own, and isn't captured. */
  'pglite-ready'() {
    const ready = Object.getOwnPropertyDescriptor(PGlite.prototype, 'ready')?.get
    assert(ready)
    const askedOnce = new WeakSet<object>()
    Object.defineProperty(PGlite.prototype, 'ready', {
      get(this: PGlite) {
        if (askedOnce.has(this)) return ready.call(this)
        askedOnce.add(this)
        return false
      },
    })
  },
  /** A transaction that rolls back announces what it wrote, as if it had committed. */
  'rollback-announced'() {
    const end = session.end
    session.end = function (action: string, ...rest: unknown[]) {
      const { transaction } = this
      if (action === 'rollback' && transaction)
        this.owner.announce([transaction, ...transaction.savepoints].flatMap((part: any) => part.changes))
      return end.call(this, action, ...rest)
    }
  },
  /** A tally keeps every count, however many changes add: it never re-anchors. */
  'tally-anchor'() {
    const of = Tally.of
    Tally.of = function (...args: Parameters<typeof of>) {
      const counted: any = of.apply(this, args)
      if (counted) counted.maxCounts = Number.POSITIVE_INFINITY
      return counted
    }
  },
  /** A cascade only reaches the groups the counts have. It bites on `SERVERS=2` only: a delete reads the rows it
   *  cascades to for the live reads of its own server, and only the other server's get a cascade as a whole. */
  'tally-cascade'() {
    const dropAll = tally.dropAll
    tally.dropAll = function (source: unknown, row: unknown) {
      return dropAll.call(this, source, row).filter((key: string) => this.groups.get(key).counts.size > 0)
    }
  },
}

/** Changes the catalog as it's loaded, before a database reads it: each database of a host gets the host's one. */
function loadedCatalog(change: (catalog: any) => void) {
  const loaded = database.loaded
  database.loaded = function (catalog: unknown, asSessionsStart: boolean) {
    change(catalog)
    return loaded.call(this, catalog, asSessionsStart)
  }
}

/** Changes the catalog as its query returns it (`CatalogRow`), before it's read. */
function catalogRow(change: (row: any) => void) {
  const ready = database.ready
  database.ready = function (connection: object, query: (text: string) => Promise<string>) {
    return ready.call(this, connection, async (text: string) => {
      const answer = await query(text)
      // The catalog's answer, told by its shape: the query's text changes with what it reads.
      const row = answer.startsWith('{') ? JSON.parse(answer) : undefined
      if (!Array.isArray(row?.functions)) return answer
      change(row)
      return JSON.stringify(row)
    })
  }
}

type QueryBeforeCommit = { text: string; done(rows: unknown[][] | undefined): void }

/** Changes the queries a statement sends before its transaction commits (`Statement.beforeCommit`). */
function queriesBeforeCommit(change: (queries: QueryBeforeCommit[]) => QueryBeforeCommit[]) {
  for (const method of ['commit', 'inOwnTransaction']) {
    const original = database[method]
    database[method] = function (...args: unknown[]) {
      const statement = original.apply(this, args)
      if (!statement.beforeCommit) return statement
      return {
        ...statement,
        beforeCommit: { ...statement.beforeCommit, queries: change(statement.beforeCommit.queries) },
      }
    }
  }
}

/** The transaction's locks are read as none: what a rule or a function of the app's wrote goes unannounced. */
function locksReadAsNone(): void {
  queriesBeforeCommit((queries) =>
    queries.map((query) => (query.text.includes('pg_locks') ? { ...query, done: () => query.done([]) } : query)),
  )
}

/** Each operand as the app sent it: a parameter's value or a constant's text, under any casts. */
function sentTexts(shape: any, params: unknown[], evaluated: unknown[]): unknown[] {
  return shape.operands.map((operand: any, i: number) => {
    const sent = /^\(*(\$(\d+)|'((?:[^']|'')*)')/.exec(operand.expression)
    if (operand.list || !sent) return evaluated[i]
    if (sent[3] !== undefined) return sent[3].replace(/''/g, "'")
    const value = params[Number(sent[2]) - 1]
    return value === null || value === undefined ? null : value instanceof Date ? value.toISOString() : String(value)
  })
}

const probe = process.env.PROBE
if (probe) {
  if (!probes[probe]) throw new Error(`Unknown PROBE=${probe}; one of ${Object.keys(probes).join(', ')}`)
  probes[probe]()
}
