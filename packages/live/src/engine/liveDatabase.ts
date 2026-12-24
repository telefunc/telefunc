export { LiveDatabase }
export type { AppStatement, FollowUp, Positional, LiveOptions, Sharing, Reservation, Engine }

import type { BroadcastTransport } from 'telefunc'
import { getOrCreate, hostLocal } from 'telefunc/__internal'
import { accessAnswered, type Catalog, type RoleAccess, type Table } from '../core/catalog.js'
import { tablesChangedBy, type Cascade } from '../core/effects.js'
import { coarsen, HIDDEN_PREFIX, PRECISION_BUDGET, rowOf, type Change, type Row } from '../core/vocabulary.js'
import { ChangeFeed, type Watching } from '../feed/changeFeed.js'
import { operandValues, type OperandValue } from '../match/operands.js'
import type { ReadShape } from '../match/readShape.js'
import { Router } from '../match/router.js'
import { currentQuery, withoutCurrentQuery, type LiveQuery } from './liveQuery.js'
import { ConnectionSession, named, type Pool, type SessionOwner } from './connection.js'
import {
  apply,
  changesOf,
  changesPath,
  decide,
  eventsOf,
  keptPlans,
  readsOrWritesRows,
  unknownChanges,
  unloggedChanges,
  withSessionSet,
  type Decision,
} from './decide.js'
import {
  ofRows,
  plansOf,
  READS_EVERYTHING,
  type Plan,
  type PositionalWrite,
  type UnknownWritePlan,
  type WritePlan,
} from './plan.js'
import { keyOfValues, SharedReads, WatchedRead, type Joined } from './sharedReads.js'
import { assert } from '../util/assert.js'

type LiveOptions = {
  /** Carries changes to the other servers.
   *  @default the installed Broadcast backend: Redis once installed, Cloudflare's on Workers, else this process
   *  @see https://telefunc.com/live#multiple-servers */
  transport?: BroadcastTransport
  /** The name the database's changes go to the other servers under. Set it when several databases with the same
   *  tables share one transport, for example a D1 database per tenant, and give it the same on every server that writes
   *  the database.
   *  @default the database's own: its name on Postgres, its file's path on SQLite, `main` on D1; a database in memory
   *  has one of its own
   *  @see https://telefunc.com/live#multiple-servers */
  name?: string
}

/** How a driver runs one statement: send `text`, give back each row's last `hiddenColumns` values (as text) to
 *  `succeeded` and the rest to the caller (no rows at all unless `returnsRows`), or call `failed`. Run the follow-ups
 *  either returns next, in order, on the same connection, before the caller can send anything else. */
type AppStatement = {
  text: string
  /** The values to send with `text`, when they aren't the caller's. */
  values?: unknown[]
  hiddenColumns: number
  returnsRows: boolean
  /** `hiddenRows`: `undefined` when the driver didn't read them all (a cursor closed before its last rows), or read
   *  them a batch at a time past `PRECISION_BUDGET` (`keepHiddenValues()`): a write then changed what it may have
   *  changed. `command`: the command tag Postgres answered, when the driver tells (a
   *  `COMMIT` that rolled back answers `ROLLBACK`). */
  succeeded(hiddenRows: (string | null)[][] | undefined, command?: string): FollowUp[]
  failed(): FollowUp[]
  /** A query of ours to send on the connection first.
   *  - `reads`: right before `text`, in the same transaction with nothing between: its rows go to `done` before
   *    `succeeded` (a write's rows before it). A driver that doesn't send it makes the write count less precisely.
   *    `positional`: the statement as a driver whose rows come as objects sends it with it (D1's `batch()`), when it
   *    returns rows of its own (`WritePlan.positional`).
   *  - `asks`: the role of the connection of a write or of a live read, or what the role sees, unknown yet: plan the
   *    statement again once it ran, which may then capture its rows, or bound the read by its result. A driver that
   *    doesn't sends it as is. */
  first?:
    | { kind: 'reads'; query: FollowUp; positional?: () => Positional | undefined }
    | { kind: 'asks'; query: FollowUp }
  /** Identical reads: `joined`, one is running: don't send this one, give the caller a copy of that one's result;
   *  `leads`, they wait for this one's: give it to them with `answered()`, `copy` making each its own, or `undefined`
   *  when it can't (they then run their own). */
  sharing?:
    | { kind: 'joined'; joined: Joined }
    | { kind: 'leads'; answered<R>(result: R, copy: (result: R) => R | undefined): void }
  /** What the statement does that a driver runs it by.
   *  - `read`: `keepsSession`, outside a transaction, setting no role, and no query of ours after it: what is planned
   *    after it on its connection may be planned before it ran; `unwatched`, outside `.live()`: sent as written, and `succeeded()` may come before its
   *    rows (as an iterator gives them).
   *  - `loggedWrite`: it may change rows, on a connection with a change log (SQLite). */
  effect?: { kind: 'read'; keepsSession: boolean; unwatched: boolean } | { kind: 'loggedWrite' }
  /** Queries of ours naming the tables a transaction changed without the catalog naming them, sent on the same
   *  connection right before it commits, with nothing else between: when one fails, the transaction rolls back and the
   *  caller gets its error. `ownTransaction`: the statement runs in a transaction of ours (`BEGIN`, the statement, the
   *  queries, `COMMIT`); otherwise it is the `COMMIT` they precede. A driver that doesn't send them leaves those
   *  changes counting for every table. */
  beforeCommit?: { queries: FollowUp[]; ownTransaction: boolean }
}

/** The statement as a driver whose rows come as objects sends it with a query read first (D1's `batch()`): each column
 *  the caller gets aliased by its position, `keys`, which rebuild its arrays, then the hidden ones; `names`: a query of
 *  ours reading no rows, which gives those columns' names. */
type Positional = { text: string; values: unknown[]; keys: string[]; names?: { text: string; values: unknown[] } }

/** How a driver that can hand its result to identical reads (`AppStatement.sharing`) returns rows: reads share only
 *  with reads whose rows come in the same form. */
type Sharing = { rowForm: string; reservation?: Reservation }

/** A read that leads identical ones before its driver got a connection (`reserveRead()`). */
type Reservation = { read: WatchedRead; lead: ReturnType<SharedReads['lead']>; generation: number; failed(): void }

/** A query whose rows (each value as text, in an array) go to `done`; `undefined` when it failed. */
type FollowUp = { text: string; values: unknown[]; done(rows: (string | null)[][] | undefined): void }

type Rows = (string | null)[][]

/** A statement of the app's as it was called: its text, and the values of its parameters. */
type Sql = { text: string; values: readonly unknown[] }

/** How a statement is planned (`statementFor()`): `live`, the `.live()` query it runs in. */
type Planning = { rewrite: boolean; live: LiveQuery | undefined; sharing: Sharing | undefined }

/** One kind of database: where its catalog comes from, and how its statements are planned. */
type Engine = {
  /** Runs the queries the catalog needs through `query`, on the connection about to be used. */
  loadCatalog(query: (text: string) => Promise<string>): Promise<Catalog>
  /** The same, on a driver that answers at once. */
  loadCatalogSync?(query: (text: string) => string): Catalog
  /** Each connection logs the rows its statements change (SQLite), once `setup` ran on it for the loaded catalog:
   *  `triggers` answers what a previous `setup` left there, `count` the connection's count of changes, which keys the
   *  log's rows, `read` the rows after a count, whose changes `changesOf` tells (`undefined` when the log may no longer
   *  hold some of them). */
  changeLog?: {
    triggers: string
    setup(catalog: Catalog, ours: string[]): string[]
    count: string
    read: string
    changesOf(rows: Rows, after: number, catalog: Catalog): Change[] | undefined
  }
  /** `searchPath`: the `search_path` of the session sending `text`; `undefined` when unknown. */
  plan(text: string, catalog: Catalog, searchPath: readonly string[] | undefined): Plan
  /** The statements of text that may hold several, each its own text; `undefined` when the parser can't read it. */
  split?(text: string): string[] | undefined
  /** The database lives in this process alone (PGlite): no other process hears of its changes. */
  inProcess?: boolean
  /** Queries about a connection's session (Postgres): `access` the role it runs as and what that role sees, `role` the
   *  same unless the role is one of those whose access is known (a JSON array), and `locked` the tables its
   *  transaction locked, once `immediate` fired its deferred triggers. Without them (SQLite), every connection runs as
   *  the catalog's role, the catalog tells what it sees, and a change to tables the catalog can't name changes every
   *  table. */
  session?: { access: string; role: string; immediate: string; locked: string }
  /** A statement that fails inside a transaction makes it roll back (Postgres). On SQLite, the transaction goes on,
   *  and what the statement changed before failing may stay (`OR FAIL`, the statements before it in a text). */
  failureAbortsTransaction: boolean
}

const MAX_PLANS = 10_000
const MAX_KNOWN_OPERANDS = 10_000
/** The savepoint the queries of ours a read needs run in, inside a transaction on Postgres. */
const PROBE = '__telefunc_live_probe'
/** What a statement nothing was added to gives the caller: its rows as they come. */
const AS_SENT = { hiddenColumns: 0, returnsRows: true }

/** A host's part of a database (`LiveDatabase.host()`): one per process, one per session Durable Object on Cloudflare. */
type Host = {
  router: Router
  shared: SharedReads
  feed: ChangeFeed | undefined
  /** The catalog it loads, the catalog generation it started in, and whether the connection loading it had the
   *  settings sessions start with. */
  loadingCatalog: { generation: number; catalog: Promise<Catalog>; asSessionsStart: boolean } | undefined
}

/** Everything one wrapped database shares between its connections: what it knows of the schema, the live reads,
 *  open transactions, and the other servers. */
class LiveDatabase {
  private readonly engine: Engine
  private catalog: Catalog | undefined
  /** How many times the catalog was forgotten: what was learned of a forgotten one is dropped. */
  private generation = 0
  private plans = new Map<string, Plan>()
  /** Each connection's session, as its statements told. */
  private readonly sessions = new WeakMap<object, ConnectionSession>()
  private readonly owner: SessionOwner = {
    announce: (changes) => this.announce(changes),
    forgetSchema: () => this.forgetSchema(),
    login: () => this.login ?? null,
  }
  /** The role the catalog was first loaded as, which every connection starts as. */
  private login: string | undefined
  /** The `search_path` sessions start with, as the catalog tells it; `undefined` when it was loaded on a connection
   *  whose settings differed. */
  private defaultSearchPath: readonly string[] | undefined
  private readonly transport: BroadcastTransport | undefined
  private readonly name: string | undefined
  /** The channel of the database's changes, named once the catalog loaded. */
  private database: string | undefined
  private readonly hosts = Symbol('@telefunc/live host')
  /** The pools of the connections `pooled()` told. */
  private readonly pools = new WeakMap<object, Pool>()
  /** What each role sees (`RoleAccess`), by role name: learned by a query run as that role. */
  private access = new Map<string, RoleAccess>()
  /** The values Postgres gave a read's operands, by its text and parameters: an identical read doesn't ask again. */
  private knownOperands = new Map<string, OperandValue[]>()

  constructor(options: LiveOptions, engine: Engine) {
    this.transport = options.transport
    this.name = options.name
    this.engine = engine
  }

  /** Whether `statementFor()` can run: the schema is loaded. */
  isReady(): boolean {
    return this.catalog !== undefined
  }

  /** Loads what `statementFor()` needs; `query` runs our catalog query on `connection`, about to be used. */
  async ready(connection: object, query: (text: string) => Promise<string>): Promise<void> {
    while (!this.catalog) {
      const host = this.host()
      const { generation } = this
      if (host.loadingCatalog?.generation !== generation) {
        const asSessionsStart = this.session(connection).answersAsOthers()
        const catalog = withoutCurrentQuery(() => this.engine.loadCatalog(query))
        host.loadingCatalog = { generation, catalog, asSessionsStart }
      }
      const loading = host.loadingCatalog
      try {
        const catalog = await loading.catalog
        // Unless the schema changed while it loaded: it may be from before the change, and loads again.
        if (generation === this.generation) this.loaded(catalog, loading.asSessionsStart)
      } finally {
        // A failure fails the statement waiting for it; the next one tries again.
        if (host.loadingCatalog === loading) host.loadingCatalog = undefined
      }
    }
  }

  /** `ready()` on a driver that answers at once, before each statement on `connection`: sets up its change log for the
   *  loaded catalog through `exec`, once per connection and catalog, again after a setup that failed. */
  readySync(
    connection: object,
    { query, exec }: { query: (text: string) => string; exec: (text: string) => void },
  ): void {
    if (!this.catalog) {
      // An engine answering at once loads its catalog at once.
      assert(this.engine.loadCatalogSync)
      this.loaded(this.engine.loadCatalogSync(query), true)
    }
    const log = this.engine.changeLog
    const session = this.session(connection)
    if (!log || session.changeLog?.generation === this.generation) return
    const count = Number(query(log.count))
    for (const statement of log.setup(this.loadedCatalog(), JSON.parse(query(log.triggers)))) exec(statement)
    session.changeLog = { generation: this.generation, upTo: count }
  }

  /** The statements of `text`, once `isReady()`, when running them one by one does what `text` does: `independent`,
   *  each on any connection (they read or write rows only); `transaction`, writes among transaction statements, each
   *  write's changes going to the savepoint it was made in; `oneTransaction`, writes Postgres runs as one transaction
   *  (none begins or ends one, or changes the schema). */
  split(text: string, as: 'independent' | 'transaction' | 'oneTransaction'): string[] | undefined {
    const path = this.defaultSearchPath
    if (as !== 'independent') return splits(this.planOf(text, path), as) ? this.engine.split?.(text) : undefined
    // Each planned alone, as it is then sent.
    const statements = this.engine.split?.(text)
    return statements?.every((statement) => readsOrWritesRows(this.planOf(statement, path))) ? statements : undefined
  }

  /** `connection`'s session, as its statements told: its transaction, and the transaction statements a driver runs
   *  without sending them through `statementFor()` (`ConnectionSession.begin()`, ...). */
  session(connection: object): ConnectionSession {
    let session = this.sessions.get(connection)
    if (!session) {
      session = new ConnectionSession(this.owner)
      this.sessions.set(connection, session)
    }
    return session
  }

  /** `connection` is one of `pool`'s: `reserveRead()` on the pool shares no read while one of them has settings that
   *  differ for good from how sessions start. `any`: it stands for any connection of the pool, which the driver doesn't
   *  tell (postgres.js): once a statement changed its settings for good, the pool's reads share nothing. */
  pooled(connection: object, pool: object, identity: 'own' | 'any'): void {
    this.session(connection).joinPool(this.poolOf(pool), identity)
  }

  /** `connection` closed. */
  connectionEnded(connection: object): void {
    this.sessions.get(connection)?.ended()
  }

  /** Called before each statement, on the connection that runs it, once `isReady()`. Without `rewrite`, the text is
   *  sent as is: its writes count as changes to their whole tables, its reads can't be bounded by their result. With
   *  `sharing`, a live read may join an identical one running (`AppStatement.sharing`). */
  statementFor(
    connection: object,
    text: string,
    values: readonly unknown[],
    { rewrite = true, sharing }: { rewrite?: boolean; sharing?: Sharing } = {},
  ): AppStatement {
    return this.planned(connection, { text, values }, { rewrite, live: currentQuery(), sharing })
  }

  /** For a driver that gets a connection after the call (a `pg.Pool`): a live read joins an identical one running, or
   *  reserves its place so that those arriving while it waits for a connection join it. */
  reserveRead(
    pool: object,
    text: string,
    values: readonly unknown[],
    rowForm: string,
  ): { kind: 'joined'; joined: Joined } | { kind: 'reserved'; reservation: Reservation } | undefined {
    const live = currentQuery()
    const { diverged, always } = this.poolOf(pool)
    if (!live || !this.isReady() || diverged > 0 || always) return undefined
    const plan = this.planOf(text, this.defaultSearchPath)
    const sql = { text, values }
    const key = plan.kind === 'read' && plan.shareable ? this.shareKey(sql, undefined, rowForm) : undefined
    if (!key || plan.kind !== 'read') return undefined
    const { shared } = this.host()
    const joined = shared.join(key, live)
    if (joined) return { kind: 'joined', joined }
    const read = this.watched(plan.shape, sql, live, undefined)
    const lead = shared.lead(key, read)
    let settled = false
    const failed = () => {
      if (settled) return
      settled = true
      read.drop()
      lead.failed()
    }
    return { kind: 'reserved', reservation: { read, lead, generation: this.generation, failed } }
  }

  /** For a statement whose text is known only once it was sent (a postgres.js template with helpers): until then, the
   *  current `.live()` query counts as changed by any write. */
  statementWithTextLater(connection: object): { sent(text: string, values: readonly unknown[]): AppStatement } {
    const live = currentQuery()
    const anything = live && this.watched(READS_EVERYTHING, { text: '', values: [] }, live, undefined)
    return {
      sent: (text, values) => {
        const statement = this.planned(connection, { text, values }, { rewrite: false, live, sharing: undefined })
        // What committed while it ran is judged now; the statement's own read takes over.
        if (live && anything) {
          anything.read.resolve(undefined)
          live.remove(anything)
        }
        return statement
      },
    }
  }

  private planned(connection: object, sql: Sql, planning: Planning): AppStatement {
    const { text, values } = sql
    const { rewrite, live, sharing } = planning
    const session = this.session(connection)
    const searchPath = this.searchPathOf(session)
    let plan = withSessionSet(this.planOf(text, searchPath), values)
    // A read planned after it on its connection runs after it: it doesn't join a read running before it.
    if (plan.kind !== 'read' || plan.role) this.host().shared.stopJoining(connection)
    // The text's other statements may name tables by a `search_path` it changes.
    if (searchPath !== undefined && changesPath(plan)) plan = withSessionSet(this.planOf(text, undefined), values)
    const facts = {
      rewrite,
      live,
      asksSession: this.engine.session !== undefined,
      logged: this.engine.changeLog !== undefined,
      access: this.access,
    }
    const decision = decide(plan, session, facts)
    // Planned on its connection, it reads no more as the read reserved before it had one.
    if (decision.kind !== 'read') sharing?.reservation?.failed()
    switch (decision.kind) {
      case 'read':
        return this.read(decision, sql, connection, planning)
      case 'widenedWrite':
        return this.widenedWrite(session, decision.plan, values)
      case 'commit':
        return this.commit(session, text, decision.chain)
      case 'readOfAnything':
        return this.readOfAnything(session, text, decision.plan, decision.live)
      case 'ownTransaction':
        return this.inOwnTransaction(session, text, decision.plan)
      case 'asWritten':
        return this.asWritten(session, text, decision)
    }
  }

  /** A statement sent as written (`Decision`), with the queries of ours it needs after it: the change log's rows, and
   *  what its connection's role sees unless known. */
  private asWritten(
    session: ConnectionSession,
    text: string,
    { plan, readsLog, asksRole }: Decision & { kind: 'asWritten' },
  ): AppStatement {
    const catalog = this.loadedCatalog()
    const logRead = (): FollowUp[] => (readsLog ? [this.logRead(session, plan, catalog)] : [])
    return {
      text,
      ...AS_SENT,
      succeeded: () => {
        this.applied(session, plan, catalog)
        return [...logRead(), ...this.accessToLearn(session)]
      },
      failed: () => {
        this.statementFailed(session, keptPlans(plan), catalog)
        return logRead()
      },
      ...(readsLog && { effect: { kind: 'loggedWrite' } }),
      ...(asksRole && { first: { kind: 'asks', query: this.roleQuery(session) } }),
    }
  }

  /** A query of ours reading the rows the connection's change log holds since the last ones read (SQLite). */
  private logRead(session: ConnectionSession, plan: Plan, catalog: Catalog): FollowUp {
    const log = this.engine.changeLog
    assert(log)
    const after = session.changeLog?.upTo ?? 0
    return {
      text: log.read,
      values: [after],
      done: (rows) => {
        this.record(session, (rows && log.changesOf(rows, after, catalog)) ?? unloggedChanges(plan), catalog)
        // Unless the write changed the schema: the log is set up again, from the count then.
        const last = rows?.at(-1)
        if (last && session.changeLog?.generation === this.generation) session.changeLog.upTo = Number(last[5])
      },
    }
  }

  /** A query of ours asking the connection's role, and what it sees unless known: one round trip. */
  private roleQuery(session: ConnectionSession): FollowUp {
    const known = JSON.stringify([...this.access.keys()])
    const { generation } = this
    return {
      text: this.sessionQueries().role,
      values: [known],
      done: (rows: Rows | undefined) => {
        // Unanswered, the role stays unknown, and the next write asks again.
        const role = this.learnAccess(rows, generation)
        if (role !== undefined) session.roleAnswered(role)
      },
    }
  }

  /** A query of ours learning what the connection's role sees of the tables, when that isn't known yet (Postgres). */
  private accessToLearn(session: ConnectionSession): FollowUp[] {
    const asked = this.engine.session
    const role = session.role()
    if (!asked || role === null || this.access.has(role)) return []
    const { generation } = this
    return [{ text: asked.access, values: [], done: (rows) => this.learnAccess(rows, generation) }]
  }

  /** Files the answer of `ACCESS_QUERY` or `ROLE_QUERY` under the role it ran as, which it returns; nothing when it
   *  failed (the next statement asks again), or the schema changed since it was asked (`generation`). */
  private learnAccess(rows: Rows | undefined, generation: number): string | undefined {
    const answer = rows?.[0]?.[0]
    if (!answer || generation !== this.generation) return undefined
    const { role, access } = accessAnswered(answer)
    if (access) this.access.set(role, access)
    return role
  }

  /** A `COMMIT`: when its transaction changed tables the catalog can't name, queries of ours name them first. `chain`:
   *  the next transaction starts once it succeeds (a `COMMIT AND CHAIN` that fails ends without one). */
  private commit(session: ConnectionSession, text: string, chain: boolean): AppStatement {
    let locked: string[] | undefined
    const queries =
      this.engine.session && session.hasUnnamed()
        ? namingQueries(this.engine.session, (tables) => (locked = tables))
        : undefined
    return {
      text,
      ...AS_SENT,
      ...(queries ? { beforeCommit: { queries, ownTransaction: false } } : {}),
      succeeded: (_, command) => {
        if (locked) session.name(locked)
        if (command === 'ROLLBACK') session.rollback(chain)
        else session.commit(chain)
        return []
      },
      // On Postgres, the transaction is over: rolled back. SQLite keeps it open (a deferred foreign key failed).
      failed: () => {
        if (this.engine.failureAbortsTransaction) session.rollback()
        return []
      },
    }
  }

  /** A statement outside a transaction that may change tables the catalog can't name: it runs in a transaction of
   *  ours, whose locks name them. */
  private inOwnTransaction(session: ConnectionSession, text: string, plan: UnknownWritePlan): AppStatement {
    let locked: string[] | undefined
    const catalog = this.loadedCatalog()
    const done = () => {
      for (const event of eventsOf(plan)) apply(event, session, this.owner)
      const changes = changesOf(plan, catalog)
      this.record(session, locked ? named(changes, locked) : changes, catalog)
    }
    return {
      ...this.sent(session, text, { done, kept: [] }),
      beforeCommit: {
        queries: namingQueries(this.sessionQueries(), (tables) => (locked = tables)),
        ownTransaction: true,
      },
    }
  }

  private read(
    { plan, asksRole }: Decision & { kind: 'read' },
    sql: Sql,
    connection: object,
    planning: Planning,
  ): AppStatement {
    const { text, values } = sql
    const { live } = planning
    // Planned again once its role was asked, it shares nothing until then: the reads that joined a read reserved before
    // it had a connection run their own.
    if (asksRole) planning.sharing?.reservation?.failed()
    const sharing = asksRole ? undefined : planning.sharing
    const session = this.session(connection)
    const keepsSession = !plan.role && !session.isOpen()
    // A read outside `.live()` is sent as written.
    if (!live) {
      const catalog = this.loadedCatalog()
      const done = () => this.applied(session, plan, catalog)
      return {
        ...this.sent(session, text, { done, kept: [] }),
        effect: { kind: 'read', keepsSession, unwatched: true },
      }
    }
    const key =
      sharing && !sharing.reservation && plan.shareable ? this.shareKey(sql, session, sharing.rowForm) : undefined
    const { shared } = this.host()
    const joined = key ? shared.join(key, live) : undefined
    if (joined) {
      const effect = { kind: 'read', keepsSession, unwatched: false } as const
      return { ...this.sent(session, text, { done: () => {}, kept: [] }), sharing: { kind: 'joined', joined }, effect }
    }
    const reservation = sharing?.reservation && this.kept(sharing.reservation, session)
    const watched = reservation?.read ?? this.watched(plan.shape, sql, live, session)
    const effect = { kind: 'read', keepsSession: keepsSession && !followsUp(watched), unwatched: false } as const
    let lead: Reservation['lead'] | undefined
    if (reservation) lead = reservation.lead
    else if (key !== undefined) lead = shared.lead(key, watched, connection)
    const asked = asksRole ? this.roleQuery(session) : undefined
    return {
      text: plan.liveText ?? text,
      ...(plan.liveText && plan.liveValues ? { values: plan.liveValues.map((i) => values[i]) } : {}),
      hiddenColumns: plan.liveText ? plan.shape.hiddenColumns.length : 0,
      returnsRows: true,
      succeeded: (hiddenRows) => {
        for (const event of eventsOf(plan)) apply(event, session, this.owner)
        const rows = plan.liveText && hiddenRows && hiddenRows.length <= PRECISION_BUDGET ? hiddenRows : undefined
        return this.resolve(watched, rows, sql, session)
      },
      failed: () => {
        if (reservation) reservation.failed()
        else {
          watched.drop()
          lead?.failed()
        }
        this.statementFailed(session, [], this.catalog)
        return []
      },
      ...(lead && { sharing: { kind: 'leads', answered: (result, copy) => lead.answered(result, copy) } }),
      // Sent as is by a driver that doesn't ask, it reads as planned; asked, the read planned again replaces it.
      ...(asked && {
        first: { kind: 'asks', query: { ...asked, done: (rows) => this.replaced(watched, asked, rows) } },
      }),
      effect,
    }
  }

  /** The role of a read's connection, or what it sees, was asked (`asked`): the read planned again replaces
   *  `watched`. */
  private replaced(watched: WatchedRead, asked: FollowUp, rows: Rows | undefined): void {
    watched.drop()
    asked.done(rows)
  }

  /** A statement of a `.live()` query the parser can't read: watched as reading every table, so that any committed
   *  write refetches it. It isn't announced as a write as well: its own change would refetch it, again and again. */
  private readOfAnything(
    session: ConnectionSession,
    text: string,
    plan: UnknownWritePlan,
    live: LiveQuery,
  ): AppStatement {
    const watched = this.watched(READS_EVERYTHING, { text: '', values: [] }, live, undefined)
    return {
      text,
      ...AS_SENT,
      succeeded: () => {
        for (const event of eventsOf(plan)) apply(event, session, this.owner)
        watched.resolve(undefined)
        return []
      },
      failed: () => {
        watched.drop()
        this.statementFailed(session, [], this.catalog)
        return []
      },
    }
  }

  /** A read reserved before it had a connection, planned for a session as sessions start, once it runs on `session`:
   *  failed, and the reads that joined it run their own, on a connection answering otherwise, or once the schema
   *  changed. */
  private kept(reservation: Reservation, session: ConnectionSession): Reservation | undefined {
    if (session.answersAsOthers() && reservation.generation === this.generation) return reservation
    reservation.failed()
    return undefined
  }

  /** A live read `live` watches, filed in the router; `session`: of the connection it runs on, once known. */
  private watched(shape: ReadShape, sql: Sql, live: LiveQuery, session: ConnectionSession | undefined): WatchedRead {
    const operandsKey = this.operandsKey(shape, sql, session)
    let operands: OperandValue[] | undefined
    if (!shape.operandQuery) operands = []
    else if (operandsKey) operands = this.knownOperands.get(operandsKey)
    const read = new WatchedRead(shape, sql.values, operands, {
      router: this.host().router,
      listen: this.listenerOf(shape),
    })
    read.watch(live)
    return read
  }

  /** Gives a read its result once the queries of ours it needs answered: the state of its tally, and its operands'
   *  values unless known. Returns those queries, for the driver to run. */
  private resolve(watched: WatchedRead, rows: Rows | undefined, sql: Sql, session: ConnectionSession): FollowUp[] {
    const { shape } = watched.read
    session.readMade(() => watched.read.undone())
    const followUps: FollowUp[] = []
    const ask = (query: { text: string; params: number[] }) =>
      new Promise<Rows | undefined>((done) =>
        followUps.push({ text: query.text, values: query.params.map((i) => sql.values[i]), done }),
      )
    const { state, operandQuery } = shape
    const answers = {
      state: rows && state && !(state.onlyWhenEmpty && rows.length > 0) ? ask(state) : undefined,
      operands: operandQuery && watched.read.operands === undefined ? ask(operandQuery) : undefined,
    }
    if (followUps.length === 0) watched.resolve(rows)
    else void this.resolveWhenAnswered(watched, rows, answers, this.operandsKey(shape, sql, session))
    // Inside a transaction on Postgres, a query of ours failing would fail the caller's: they run in a savepoint of
    // ours, rolled back after them, which they leave as it was, failed or not.
    if (followUps.length === 0 || !session.isOpen() || !this.engine.failureAbortsTransaction) return followUps
    const ours = (text: string): FollowUp => ({ text, values: [], done() {} })
    return [
      ours(`SAVEPOINT ${PROBE}`),
      ...followUps,
      ours(`ROLLBACK TO SAVEPOINT ${PROBE}`),
      ours(`RELEASE SAVEPOINT ${PROBE}`),
    ]
  }

  /** `answers`: the rows of the queries of ours `resolve()` sent, when it sent them. */
  private async resolveWhenAnswered(
    watched: WatchedRead,
    rows: Rows | undefined,
    answers: { state: Promise<Rows | undefined> | undefined; operands: Promise<Rows | undefined> | undefined },
    operandsKey: string | undefined,
  ): Promise<void> {
    const { generation } = this
    const [state, operandAnswer] = await Promise.all([answers.state, answers.operands])
    const operandRow = operandAnswer?.[0]
    // Not answered, or not as asked: they stay unknown, and any change to the tables counts.
    const operands = operandRow && operandValues(watched.read.shape.operands, operandRow)
    // Unless the schema changed meanwhile: an identical read may then mean other values.
    if (operands && operandsKey && generation === this.generation) {
      if (this.knownOperands.size >= MAX_KNOWN_OPERANDS) this.knownOperands.clear()
      this.knownOperands.set(operandsKey, operands)
    }
    watched.resolve(rows, state, operands)
  }

  /** What makes two reads' operands the same values; `undefined` when they may not be: the connection's settings may
   *  differ from how sessions start (`session`, once known), or a `LIKE` pattern's value may differ on another
   *  connection. */
  private operandsKey(shape: ReadShape, sql: Sql, session: ConnectionSession | undefined): string | undefined {
    if ((session && !session.answersAsOthers()) || shape.operandQuery?.perConnection) return undefined
    const valuesKey = keyOfValues(sql.values)
    return valuesKey === undefined ? undefined : `${valuesKey}\0${sql.text}`
  }

  /** What makes two live reads return the same rows (`SharedReads`); `undefined` when they may not: in a transaction,
   *  or on a connection whose settings may differ from how sessions start (`session`, once known). */
  private shareKey(sql: Sql, session: ConnectionSession | undefined, rowForm: string): string | undefined {
    if (session && (session.isOpen() || !session.answersAsOthers())) return undefined
    const valuesKey = keyOfValues(sql.values)
    return valuesKey === undefined ? undefined : `${this.generation}\0${rowForm}\0${valuesKey}\0${sql.text}`
  }

  /** A statement sent as `text`, giving the caller its rows: once it succeeded, `done` records what it did; failed on
   *  SQLite, it did what the statements `kept` do (`keptPlans()`). */
  private sent(
    session: ConnectionSession,
    text: string,
    { done, kept }: { done: (rows: Rows | undefined) => void; kept: Plan[] },
  ): AppStatement {
    const catalog = this.catalog
    return {
      text,
      ...AS_SENT,
      succeeded: (rows) => {
        done(rows)
        return []
      },
      failed: () => {
        this.statementFailed(session, kept, catalog)
        return []
      },
    }
  }

  /** Applies to `session` what `plan`'s statements did, in order, and records what they changed, once they succeeded.
   *  `catalog`: the one they were planned with. */
  private applied(session: ConnectionSession, plan: Plan, catalog: Catalog): void {
    for (const each of plansOf(plan)) {
      for (const event of eventsOf(each)) apply(event, session, this.owner)
      this.record(session, changesOf(each, catalog), catalog)
    }
  }

  /** Records `changes` on `session`, each also as a change to the tables its table's rows are rows of too
   *  (`Table.ancestors`), or may be (`Table.descendants`), by the columns of the same names, in `catalog`, the one
   *  the statement was planned with. Past `PRECISION_BUDGET` of those, as changes to any row of their tables. */
  private record(session: ConnectionSession, changes: Change[], catalog: Catalog): void {
    session.record(withRelatives(changes, catalog, PRECISION_BUDGET) ?? withRelatives(coarsen(changes), catalog))
  }

  /** A statement failed: on Postgres, its transaction rolls back; on SQLite, it did what the statements `kept` do. */
  private statementFailed(session: ConnectionSession, kept: Plan[], catalog: Catalog | undefined): void {
    if (this.engine.failureAbortsTransaction) session.failed()
    else
      for (const plan of kept) {
        // A statement whose plans are kept was planned with a catalog.
        assert(catalog)
        this.applied(session, plan, catalog)
      }
  }

  /** `plan`, sent with images of the rows it writes, and the rows it will write as they are before it when the driver
   *  sends `readsFirst`; a delete with the rows of the cascades a live read here reads (`WritePlan.cascades`). */
  private widenedWrite(session: ConnectionSession, plan: WritePlan, values: readonly unknown[]): AppStatement {
    const catalog = this.loadedCatalog()
    const { generation } = this
    const cascades = plan.cascades ? this.cascadesRead(plan.cascades.of, session) : []
    const inReturning = plan.cascades?.at === undefined ? [] : cascades
    let before: Rows | undefined
    let cascaded: unknown[][][] | undefined
    const done = (rows: Rows | undefined) => {
      // The schema changed while it ran: its tables may be others now, which the reads made since watch.
      if (generation !== this.generation) {
        session.record([{ table: '*', kind: 'unknown' }])
        return
      }
      // An array of images for each row deleted, in the columns past the write's own images.
      if (rows && inReturning.length > 0)
        cascaded = inReturning.map((_, i) => rows.flatMap((row) => JSON.parse(row[plan.images.length + i] ?? '[]')))
      const changes = this.changesOfWrite(plan, catalog, rows, {
        before,
        cascaded: cascaded && { of: cascades, rows: cascaded },
      })
      this.record(session, changes, catalog)
    }
    const sent = {
      ...this.sent(session, withColumns(plan, inReturning), { done, kept: keptPlans(plan) }),
      hiddenColumns: plan.images.length + inReturning.length,
      ...(plan.params && { values: plan.params.map((i) => values[i]) }),
      returnsRows: plan.hadReturning,
    }
    const { positional } = plan
    const reads = (query: FollowUp): AppStatement => ({
      ...sent,
      first: { kind: 'reads', query, ...(positional && { positional: () => bound(positional(), values) }) },
    })
    if (plan.readsFirst) {
      const { text, params } = plan.readsFirst
      return reads({ text, values: params.map((i) => values[i]), done: (rows) => void (before = rows) })
    }
    if (cascades.length === inReturning.length) return sent
    return reads(cascadesFirst(cascades, values, (images) => (cascaded = images)))
  }

  /** Of `cascades`, those to read: a live read here reads their table or one past it, and the connection's role reads
   *  their rows unfiltered, as the cascades before them, which they're read through. */
  private cascadesRead(cascades: Cascade[], session: ConnectionSession): Cascade[] {
    const role = session.role()
    const access = role === null ? undefined : this.access.get(role)
    const { router } = this.host()
    return cascades.flatMap((cascade) => {
      const seen = access?.tables.get(cascade.table.id)
      if (!seen?.readable || seen.rowSecurity || !cascade.reach.some((table) => router.watches(table))) return []
      return [cascade, ...this.cascadesRead(cascade.next, session)]
    })
  }

  /** `before`: what `readsFirst` read, when the driver sent it; `cascaded`: the images of the rows of each cascade
   *  read, when they were. */
  private changesOfWrite(
    plan: WritePlan,
    catalog: Catalog,
    rows: Rows | undefined,
    { before, cascaded }: { before: Rows | undefined; cascaded: { of: Cascade[]; rows: unknown[][][] } | undefined },
  ): Change[] {
    const whole = () => unknownChanges(ofRows(tablesChangedBy([[plan.table.id, undefined]], catalog)))
    if (!rows || rows.length > PRECISION_BUDGET || (before?.length ?? 0) > PRECISION_BUDGET) return whole()
    // An upsert's `RETURNING` doesn't tell an inserted row from an updated one: the rows it conflicted with do.
    if (plan.readsFirst && plan.statement === 'insert' && !before) return whole()
    const changes = before ? pairedChanges(plan, rows, before) : this.returnedChanges(plan, rows)
    // A write that changed no row fired no row trigger and no foreign key action.
    if (plan.alsoWritesPerRow && rows.length === 0) return changes
    const read = cascaded && cascaded.rows.flat().length <= PRECISION_BUDGET ? cascaded : undefined
    if (!read) return [...changes, ...cascadedDeletes(plan, changes), ...unknownChanges(plan.alsoWrites)]
    // Only a plan with cascades reads them.
    assert(plan.cascades)
    return [...changes, ...cascadeChanges(plan.cascades, read), ...cascadedDeletes(plan, changes, read.of)]
  }

  /** The changes of a write whose `RETURNING` gives all it knows of its rows. */
  private returnedChanges(plan: WritePlan, rows: Rows): Change[] {
    const changes: Change[] = []
    for (const row of rows) {
      const image = (which: WritePlan['images'][number]) => row[plan.images.indexOf(which)]
      const now = imageOf(image('new'), plan.table)
      const old = imageOf(image('old'), plan.table)
      // An upsert's `old` is all `NULL` when it inserted.
      const [key] = plan.table.primaryKey
      const inserted = image('inserted') === 'true' || (old !== undefined && key !== undefined && old[key] === null)
      // A delete returns its rows' old images, an insert or an update their new ones.
      if (plan.statement === 'delete') {
        assert(old)
        changes.push({ table: plan.table.id, kind: 'delete', old })
        continue
      }
      assert(now)
      if ((plan.statement === 'insert' && plan.assigned.length === 0) || inserted)
        changes.push({ table: plan.table.id, kind: 'insert', new: now })
      else changes.push({ table: plan.table.id, kind: 'update', old: old ?? assumedOld(now, plan), new: now })
    }
    return changes
  }

  private announce(changes: Change[]): void {
    const host = this.host()
    route(host.router, changes)
    this.feedOf(host).publish(changes)
  }

  /** The queries of the engine's sessions, which a statement is planned to ask only on an engine that has them. */
  private sessionQueries(): NonNullable<Engine['session']> {
    assert(this.engine.session)
    return this.engine.session
  }

  /** The catalog, which `ready()` loads before any statement is planned. */
  private loadedCatalog(): Catalog {
    assert(this.catalog)
    return this.catalog
  }

  /** This host's part: its live reads, the reads running that others join, its feed and its catalog load. What a host
   *  does on I/O, it does itself: workerd lets no Durable Object use the I/O of another (the WebSocket a stale signal
   *  goes out on), and a load another one started never settles once that one is reset. */
  private host(): Host {
    return hostLocal(this.hosts, () => ({
      router: new Router(),
      shared: new SharedReads(),
      feed: undefined,
      loadingCatalog: undefined,
    }))
  }

  /** `host`'s feed, once the catalog named the database. */
  private feedOf(host: Host): ChangeFeed {
    const { database } = this
    assert(database !== undefined)
    host.feed ??= new ChangeFeed(this.transport, database, (changes) => this.changedRemotely(host, changes))
    return host.feed
  }

  /** Changes another host committed: a schema change makes this one load the catalog again too. */
  private changedRemotely(host: Host, changes: Change[]): void {
    if (changes.some((change) => change.kind === 'schema')) this.forgetSchema()
    route(host.router, changes)
  }

  /** What unqualified names on `session` resolve against; `undefined` when unknown. Postgres skips the schemas of a
   *  `search_path` its role may not use: unknown, until what the role may use is, unless it names one schema (a name
   *  not in it then names no table). */
  private searchPathOf(session: ConnectionSession): readonly string[] | undefined {
    const searchPath = session.searchPath()
    if (searchPath === 'unknown') return undefined
    if (searchPath === 'default') return this.defaultSearchPath
    if (searchPath.length <= 1) return searchPath
    const role = session.role()
    const usable = role === null ? undefined : this.access.get(role)?.schemas
    return usable && searchPath.filter((schema) => usable.has(schema))
  }

  /** `text`'s plan, once `isReady()`, for a session with `searchPath`. */
  private planOf(text: string, searchPath: readonly string[] | undefined): Plan {
    const key = `${searchPath === undefined ? '?' : JSON.stringify(searchPath)}\0${text}`
    let plan = this.plans.get(key)
    if (!plan) {
      if (this.plans.size >= MAX_PLANS) this.plans.clear()
      plan = this.engine.plan(text, this.loadedCatalog(), searchPath)
      this.plans.set(key, plan)
    }
    return plan
  }

  private poolOf(pool: object): Pool {
    let state = this.pools.get(pool)
    if (!state) {
      state = { diverged: 0, always: false }
      this.pools.set(pool, state)
    }
    return state
  }

  /** `asSessionsStart`: it was loaded on a connection with the settings sessions start with, its `search_path` theirs. */
  private loaded(catalog: Catalog, asSessionsStart: boolean): void {
    this.catalog = catalog
    this.defaultSearchPath = asSessionsStart ? catalog.defaultSearchPath : undefined
    this.login ??= this.catalog.role
    this.access.set(this.catalog.role, { tables: this.catalog.access, schemas: this.catalog.schemas })
    // The app's name for the database, or its own. One no other process opens is a channel of its own: another one in
    // this process is another database.
    this.database ??=
      this.name ?? ((!this.engine.inProcess && this.catalog.database) || `in-process ${crypto.randomUUID()}`)
  }

  private forgetSchema(): void {
    this.catalog = undefined
    this.generation++
    this.plans = new Map()
    this.knownOperands = new Map()
    // The tables may be others: each role's access is learned again.
    this.access = new Map()
  }

  /** What listens to the other servers' changes to the tables `shape` reads, on each call (`ChangeFeed.watch()`): a
   *  row's change goes to its table only, a change to any row of any table to `*`. */
  private listenerOf(shape: ReadShape): () => Watching {
    const { aliases, alsoReads } = shape
    const tables =
      alsoReads === 'all'
        ? [...this.loadedCatalog().tables.keys()]
        : [...aliases.map((alias) => alias.table.id), ...alsoReads]
    const feed = this.feedOf(this.host())
    return () => withoutCurrentQuery(() => feed.watch(['*', ...tables]))
  }
}

/** Whether queries of ours run on a read's connection after it (`LiveDatabase.resolve()`), as of its session: a
 *  `SET TIME ZONE` sent before them would change what they mean. */
function followsUp({ read }: WatchedRead): boolean {
  const { state, operandQuery } = read.shape
  return state !== undefined || (operandQuery !== undefined && read.operands === undefined)
}

/** `changes`, each also as a change to the tables its table's rows are rows of too, or may be; `undefined` past
 *  `budget` of them. */
function withRelatives(changes: Change[], catalog: Catalog): Change[]
function withRelatives(changes: Change[], catalog: Catalog, budget: number): Change[] | undefined
function withRelatives(changes: Change[], catalog: Catalog, budget = Number.POSITIVE_INFINITY): Change[] | undefined {
  const recorded: Change[] = []
  for (const change of changes) {
    recorded.push(change)
    const table = catalog.tables.get(change.table)
    if (!table) continue
    for (const id of table.ancestors) recorded.push({ ...change, table: id })
    for (const id of table.descendants) recorded.push({ ...change, table: id })
    if (recorded.length > budget) return undefined
  }
  return recorded
}

function route(router: Router, changes: Change[]): void {
  for (const change of changes) router.route(change)
}

/** The rows a foreign key's `ON DELETE CASCADE` deletes, found by the key of each deleted parent (what deleting them
 *  changes in turn is in `WritePlan.alsoWrites`), but those of the cascades `read`. */
function cascadedDeletes(plan: WritePlan, changes: Change[], read: Cascade[] = []): Change[] {
  const keys =
    plan.statement === 'delete'
      ? plan.table.referencedBy.filter((k) => k.onDelete === 'c' && k.column && !read.some((c) => c.key === k))
      : []
  const deletes: Change[] = []
  for (const { table, column, parentColumn } of keys) {
    // A key of one column names both.
    assert(column !== undefined)
    assert(parentColumn !== undefined)
    for (const change of changes) {
      if (change.kind !== 'delete') continue
      const old = { [column]: change.old[parentColumn] ?? null }
      deletes.push({ table, kind: 'delete', old, several: true })
    }
  }
  return deletes
}

/** The changes of the cascades `read`, from the images of their rows: each deleted, or its key set to `NULL` or to its
 *  default (unknown); and what the delete changes besides, as a whole: what their rows' triggers write, and the
 *  cascades not read. */
function cascadeChanges(
  cascades: NonNullable<WritePlan['cascades']>,
  read: { of: Cascade[]; rows: unknown[][][] },
): Change[] {
  const changes: Change[] = []
  const also = new Set(cascades.alsoWrites)
  const add = (tables: ReadonlySet<string>) => tables.forEach((table) => also.add(table))
  const walk = (of: Cascade[]) => {
    for (const cascade of of) {
      const at = read.of.indexOf(cascade)
      if (at === -1) {
        add(cascade.whole)
        continue
      }
      add(cascade.alsoWrites)
      walk(cascade.next)
      const { table, key, write } = cascade
      const images = read.rows[at]
      assert(images)
      // A cascade read is found by its key's one column.
      const { column } = key
      assert(column !== undefined)
      for (const image of images) {
        const old = rowOf(table.columns.map((c, i) => [c.name, (image as unknown[])[i] ?? null]))
        if (write === 'delete') changes.push({ table: table.id, kind: 'delete', old })
        else {
          const { [column]: _, ...kept } = old
          changes.push({
            table: table.id,
            kind: 'update',
            old,
            new: key.onDelete === 'n' ? { ...kept, [column]: null } : kept,
          })
        }
      }
    }
  }
  walk(cascades.of)
  return [...changes, ...unknownChanges(also)]
}

/** `plan`'s text with a column of each of `cascades` after its images (Postgres: `WritePlan.cascades`). */
function withColumns(plan: WritePlan, cascades: Cascade[]): string {
  if (cascades.length === 0) return plan.text
  const at = plan.cascades?.at
  assert(at !== undefined)
  const columns = cascades.map((c, i) => `, ${c.read.text} AS "${HIDDEN_PREFIX}${plan.images.length + i}"`)
  return plan.text.slice(0, at) + columns.join('') + plan.text.slice(at)
}

/** A query of ours reading the rows of `cascades` (SQLite: `WritePlan.cascades`), each with its cascade's index:
 *  `done` gets the images of each one's. */
function cascadesFirst(
  cascades: Cascade[],
  values: readonly unknown[],
  done: (images: unknown[][][] | undefined) => void,
): FollowUp {
  return {
    text: cascades.map((c, i) => `SELECT ${i} AS "${HIDDEN_PREFIX}c", ${c.read.text}`).join(' UNION ALL '),
    values: cascades.flatMap((c) => c.read.params.map((i) => values[i])),
    done: (rows) =>
      done(rows && cascades.map((_, i) => rows.filter((r) => Number(r[0]) === i).map((r) => JSON.parse(String(r[1]))))),
  }
}

/** `positional` with the app's `values` its texts take. */
function bound(positional: PositionalWrite | undefined, values: readonly unknown[]): Positional | undefined {
  if (!positional) return undefined
  const { text, params, keys, names } = positional
  const of = (params: number[]) => params.map((i) => values[i])
  return { text, values: of(params), keys, ...(names && { names: { text: names.text, values: of(names.params) } }) }
}

/** Whether a text planned as `plan` runs as its statements one by one in a transaction (`LiveDatabase.split()`). */
function splits(plan: Plan, as: 'transaction' | 'oneTransaction'): boolean {
  const plans = plansOf(plan)
  switch (as) {
    case 'transaction':
      return (
        plan.kind === 'several' &&
        plans.some((p) => p.kind === 'transaction') &&
        plans.some((p) => p.kind === 'logged' || p.kind === 'write' || p.kind === 'unknownWrite')
      )
    case 'oneTransaction':
      return (
        plan.kind === 'several' &&
        plans.some((p) => p.kind === 'write' || p.kind === 'unknownWrite') &&
        plans.every((p) => readsOrWritesRows(p) || p.kind === 'session' || p.kind === 'none')
      )
  }
}

/** The table a row of `locked` names. */
function lockedTable([table]: (string | null)[]): string {
  assert(typeof table === 'string')
  return table
}

/** Queries naming the tables a transaction changed, for `AppStatement.beforeCommit`: `named` gets them. */
function namingQueries(session: NonNullable<Engine['session']>, named: (tables: string[]) => void): FollowUp[] {
  return [
    // Its deferred triggers fire now: the tables they write are locked before the locks are read.
    { text: session.immediate, values: [], done: () => {} },
    { text: session.locked, values: [], done: (rows) => rows && named(rows.map(lockedTable)) },
  ]
}

function imageOf(text: string | null | undefined, table: Table): Row | undefined {
  if (typeof text !== 'string') return undefined
  const values = JSON.parse(text) as unknown[]
  return rowOf(table.columns.map((c, i) => [c.name, values[i] ?? null]))
}

/** The changes of a write whose rows `before` it are known (`WritePlan.readsFirst`): each new row is an update of the
 *  old row with its key (an upsert's conflict target, else the primary key), or an insert. An old row no new row has
 *  the key of had its key changed, or an upsert's `WHERE` skipped it: it counts as deleted. */
function pairedChanges(plan: WritePlan, rows: Rows, before: Rows): Change[] {
  const { table } = plan
  const key = plan.conflictTarget ?? table.primaryKey
  const keyOf = (row: Row) => JSON.stringify(key.map((c) => row[c]))
  const olds = new Map<string, Row[]>()
  for (const [image] of before) {
    const old = imageOf(image, table)
    assert(old)
    getOrCreate(olds, keyOf(old), () => []).push(old)
  }
  const changes: Change[] = rows.map((row): Change => {
    const now = imageOf(row[plan.images.indexOf('new')], table)
    assert(now)
    const old = key.length > 0 ? olds.get(keyOf(now))?.pop() : undefined
    return old ? { table: table.id, kind: 'update', old, new: now } : { table: table.id, kind: 'insert', new: now }
  })
  for (const remaining of olds.values())
    for (const old of remaining) changes.push({ table: table.id, kind: 'delete', old })
  return changes
}

/** The row before an `UPDATE`, as far as Postgres < 18 tells: the columns it didn't assign kept their value, but for
 *  generated ones; none did when a trigger may change any. */
function assumedOld(now: Row, { table, assigned }: WritePlan): Row {
  if (table.updateChangesOtherColumns) return {}
  const kept = table.columns.filter((c) => !c.generated && !assigned.includes(c.name))
  return rowOf(kept.map((c) => [c.name, now[c.name]]))
}
