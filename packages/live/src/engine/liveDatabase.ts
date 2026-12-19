export { LiveDatabase }
export type { Statement, FollowUp, LiveOptions, Sharing, Reservation, Engine }

import type { BroadcastTransport } from 'telefunc'
import { hostLocal } from 'telefunc/__internal'
import { accessAnswered, type Access, type Catalog, type Table } from '../core/catalog.js'
import { tablesChangedBy, type Cascade } from '../core/effects.js'
import {
  HIDDEN_PREFIX,
  PRECISION_BUDGET,
  rowOf,
  SCHEMA_CHANGE,
  UNNAMED,
  type Change,
  type Row,
} from '../core/vocabulary.js'
import { ChangeFeed } from '../feed/changeFeed.js'
import { operandValues, type OperandValue } from '../match/operands.js'
import type { ReadShape } from '../match/readShape.js'
import { Router } from '../match/router.js'
import { currentQuery, type LiveQuery } from './liveQuery.js'
import { ConnectionSession, named, type Pool, type SessionOwner } from './connection.js'
import {
  ofRows,
  READS_EVERYTHING,
  setConfigsChange,
  type ChangedTables,
  type Plan,
  type RoleChange,
  type SettingsChange,
  type TransactionAction,
  type WritePlan,
} from './plan.js'
import { keyOfValues, SharedReads, WatchedRead, type Joined } from './sharedReads.js'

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
type Statement = {
  text: string
  /** The values to send with `text`, when they aren't the caller's. */
  values?: unknown[]
  hiddenColumns: number
  returnsRows: boolean
  /** `hiddenRows`: `undefined` when the driver didn't read them all (a cursor closed before its last rows): a write
   *  then changed what it may have changed. `command`: the command tag Postgres answered, when the driver tells (a
   *  `COMMIT` that rolled back answers `ROLLBACK`). */
  succeeded(hiddenRows: (string | null)[][] | undefined, command?: string): FollowUp[]
  failed(): FollowUp[]
  /** A query of ours to send right before `text`, in the same transaction with nothing between: its rows go to `done`
   *  before `succeeded` (a write's rows before it). A driver that doesn't send it makes the write count less precisely. */
  readsFirst?: FollowUp
  /** The statement as a driver whose rows come as objects with `readsFirst` sends it (D1's `batch()`): each column the
   *  caller gets aliased by its position, `keys`, which rebuild its arrays, then the hidden ones; `names`: a query of
   *  ours reading no rows, which gives those columns' names. */
  positional?: { text: string; values: unknown[]; keys: string[]; names?: { text: string; values: unknown[] } }
  /** A write that runs as a role its connection doesn't know yet: run this query of ours on the connection first,
   *  then plan the statement again, which may then capture its rows. A driver that doesn't sends it as is. */
  asks?: FollowUp
  /** Identical reads wait for this one's result: give it to them with `answered()`. */
  leads: boolean
  /** Gives the result to the identical reads that joined this one; `copy` makes each its own, or `undefined` when it
   *  can't (they then run their own). */
  answered<R>(result: R, copy: (result: R) => R | undefined): void
  /** An identical read is running: don't send this one, give the caller a copy of that one's result. */
  joined?: Joined
  /** A read outside a transaction that sets no role: what is planned after it on its connection may be planned before
   *  it ran. */
  keepsSession?: boolean
  /** A read outside `.live()`: sent as written, and `succeeded()` may come before its rows (as an iterator gives them). */
  unwatched?: boolean
  /** A statement that may change rows, on a connection with a change log (SQLite). */
  writes?: boolean
  /** Queries of ours naming the tables a transaction changed without the catalog naming them, sent on the same
   *  connection right before it commits, with nothing else between: when one fails, the transaction rolls back and the
   *  caller gets its error. `ownTransaction`: the statement runs in a transaction of ours (`BEGIN`, the statement, the
   *  queries, `COMMIT`); otherwise it is the `COMMIT` they precede. A driver that doesn't send them leaves those
   *  changes counting for every table. */
  beforeCommit?: { queries: FollowUp[]; ownTransaction: boolean }
}

/** How a driver that can hand its result to identical reads (`Statement.answered()`) returns rows: reads share only
 *  with reads whose rows come in the same form. */
type Sharing = { rowForm: string; reservation?: Reservation }

/** A read that leads identical ones before its driver got a connection (`reserveRead()`). */
type Reservation = { read: WatchedRead; lead: ReturnType<SharedReads['lead']>; generation: number; failed(): void }

/** A query whose rows (each value as text, in an array) go to `done`; `undefined` when it failed. */
type FollowUp = { text: string; values: unknown[]; done(rows: (string | null)[][] | undefined): void }

type Rows = (string | null)[][]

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

/** A host's part of a database (`LiveDatabase.host()`): one per process, one per session Durable Object on Cloudflare. */
type Host = {
  router: Router
  shared: SharedReads
  feed: ChangeFeed | undefined
  /** The catalog it loads, and the catalog generation it started in. */
  loadingCatalog: { generation: number; catalog: Promise<Catalog> } | undefined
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
  private readonly transport: BroadcastTransport | undefined
  private readonly name: string | undefined
  /** The channel of the database's changes, named once the catalog loaded. */
  private database: string | undefined
  private readonly hosts = Symbol('@telefunc/live host')
  /** The pools of the connections `pooled()` told. */
  private readonly pools = new WeakMap<object, Pool>()
  /** What each role sees of the tables (`Access`), by role name: learned by a query run as that role. */
  private access = new Map<string, Map<string, Access>>()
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

  /** Loads what `statementFor()` needs; `query` runs our catalog query on the connection about to be used. */
  async ready(query: (text: string) => Promise<string>): Promise<void> {
    while (!this.catalog) {
      const host = this.host()
      const { generation } = this
      if (host.loadingCatalog?.generation !== generation)
        host.loadingCatalog = { generation, catalog: this.engine.loadCatalog(query) }
      const loading = host.loadingCatalog
      try {
        const catalog = await loading.catalog
        // Unless the schema changed while it loaded: it may be from before the change, and loads again.
        if (generation === this.generation) this.loaded(catalog)
      } finally {
        // A failure fails the statement waiting for it; the next one tries again.
        if (host.loadingCatalog === loading) host.loadingCatalog = undefined
      }
    }
  }

  /** `ready()` on a driver that answers at once, before each statement on `connection`: sets up its change log for the
   *  loaded catalog through `exec`, once per connection and catalog, again after a setup that failed. */
  readySync(connection: object, { query, exec }: { query(text: string): string; exec(text: string): void }): void {
    if (!this.catalog) this.loaded(this.engine.loadCatalogSync!(query))
    const log = this.engine.changeLog
    const session = this.session(connection)
    if (!log || session.changeLog?.generation === this.generation) return
    const count = Number(query(log.count))
    for (const statement of log.setup(this.catalog!, JSON.parse(query(log.triggers)))) exec(statement)
    session.changeLog = { generation: this.generation, upTo: count }
  }

  /** The statements of `text`, once `isReady()`, when sent one by one on any connection they do what `text` does: each
   *  reads or writes rows, none begins a transaction, changes the schema or sets a `PRAGMA`. */
  statementsOf(text: string): string[] | undefined {
    const statements = this.engine.split?.(text)
    return statements?.every((statement) => readsOrWritesRows(this.planOf(statement, this.catalog!.defaultSearchPath)))
      ? statements
      : undefined
  }

  /** The statements of `text`, once `isReady()`, when it holds both writes and transaction statements: run one by one,
   *  each write's changes go to the transaction and the savepoint it was made in. */
  transactionSteps(text: string): string[] | undefined {
    const plan = this.planOf(text, this.catalog!.defaultSearchPath)
    if (plan.kind !== 'several' || !plan.plans.some((p) => p.kind === 'transaction')) return undefined
    const writes = plan.plans.some((p) => p.kind === 'logged' || p.kind === 'write' || p.kind === 'unknownWrite')
    return writes ? this.engine.split?.(text) : undefined
  }

  /** The statements of a text of several that writes rows, once `isReady()`, when one by one in a transaction they do
   *  what the text does (Postgres runs it as one transaction): none begins or ends a transaction, or changes the
   *  schema, which some statements can't do in one. */
  oneTransactionSteps(text: string): string[] | undefined {
    const plan = this.planOf(text, this.catalog!.defaultSearchPath)
    if (plan.kind !== 'several' || !plan.plans.some((p) => p.kind === 'write' || p.kind === 'unknownWrite'))
      return undefined
    const inOne = plan.plans.every((p) => readsOrWritesRows(p) || p.kind === 'session' || p.kind === 'none')
    return inOne ? this.engine.split?.(text) : undefined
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
   *  `sharing`, a live read may join an identical one running (`Statement.joined`). */
  statementFor(
    connection: object,
    text: string,
    values: readonly unknown[],
    { rewrite = true, sharing }: { rewrite?: boolean; sharing?: Sharing } = {},
  ): Statement {
    return this.planned(connection, text, values, rewrite, currentQuery(), sharing)
  }

  /** For a driver that gets a connection after the call (a `pg.Pool`): a live read joins an identical one running, or
   *  reserves its place so that those arriving while it waits for a connection join it. */
  reserveRead(
    pool: object,
    text: string,
    values: readonly unknown[],
    rowForm: string,
  ): { joined: Joined } | { reservation: Reservation } | undefined {
    const live = currentQuery()
    const { diverged, always } = this.poolOf(pool)
    if (!live || !this.isReady() || diverged > 0 || always) return undefined
    const plan = this.planOf(text, this.catalog!.defaultSearchPath)
    const key = plan.kind === 'read' && plan.shareable ? this.shareKey(text, values, undefined, rowForm) : undefined
    if (!key || plan.kind !== 'read') return undefined
    const { shared } = this.host()
    const joined = shared.join(key, live)
    if (joined) return { joined }
    const read = this.watched(plan.shape, text, values, live, undefined)
    const lead = shared.lead(key, read)
    let settled = false
    const failed = () => {
      if (settled) return
      settled = true
      read.drop()
      lead.failed()
    }
    return { reservation: { read, lead, generation: this.generation, failed } }
  }

  /** For a statement whose text is known only once it was sent (a postgres.js template with helpers): until then, the
   *  current `.live()` query counts as changed by any write. */
  statementWithTextLater(connection: object): { sent(text: string, values: readonly unknown[]): Statement } {
    const live = currentQuery()
    const anything = live && this.watched(READS_EVERYTHING, '', [], live, undefined)
    return {
      sent: (text, values) => {
        const statement = this.planned(connection, text, values, false, live, undefined)
        // What committed while it ran is judged now; the statement's own read takes over.
        if (live && anything) {
          anything.read.resolve(undefined)
          live.remove(anything)
        }
        return statement
      },
    }
  }

  /** `live`: the `.live()` query the statement runs in. */
  private planned(
    connection: object,
    text: string,
    values: readonly unknown[],
    rewrite: boolean,
    live: LiveQuery | undefined,
    sharing: Sharing | undefined,
  ): Statement {
    const searchPath = this.searchPathOf(this.session(connection))
    let plan = withSessionSet(this.planOf(text, searchPath), values)
    // A read planned after it on its connection runs after it: it doesn't join a read running before it.
    if (plan.kind !== 'read' || plan.role) this.host().shared.stopJoining(connection)
    // The text's other statements may name tables by a `search_path` it changes.
    if (searchPath !== undefined && changesPath(plan)) plan = withSessionSet(this.planOf(text, undefined), values)
    switch (plan.kind) {
      case 'read':
        return this.read(rewrite ? plan : { ...plan, liveText: undefined }, text, values, connection, live, sharing)
      case 'write':
        // Sent as written, a write changes its table as a whole.
        if (!rewrite || !this.widens(plan, connection)) break
        return this.widenedWrite(connection, plan, values)
      case 'transaction':
        if (plan.action === 'commit') return this.commit(connection, text, plan.chain)
        break
      case 'unknownWrite':
        if (plan.unread && live) return this.readOfAnything(connection, text, plan, live)
        if (rewrite && isUnnamed(plan) && this.engine.session && !this.session(connection).isOpen())
          return this.inOwnTransaction(connection, text, plan)
    }
    const sent = this.statement(
      connection,
      text,
      0,
      () => this.changesOf(plan, connection),
      () => this.keptChanges(plan, connection),
    )
    const statement = this.learningAccess(connection, this.withChangeLog(connection, sent, plan))
    const session = this.engine.session
    if (!session || plan.kind !== 'write' || !rewrite || this.session(connection).role() !== null) return statement
    // The role, and what it sees unless known: one round trip.
    const known = JSON.stringify([...this.access.keys()])
    const { generation } = this
    const asks = {
      text: session.role,
      values: [known],
      done: (rows: Rows | undefined) => this.roleAnswered(connection, rows, generation),
    }
    return { ...statement, asks }
  }

  /** On a connection with a change log (SQLite): a write reads the rows logged since the last ones read, once it ran,
   *  whether it succeeded or failed. Not read, the write changed what it may have changed. */
  private withChangeLog(connection: object, statement: Statement, plan: Plan): Statement {
    const log = this.engine.changeLog
    if (!log || !(plan.kind === 'logged' || plan.kind === 'unknownWrite' || plan.kind === 'several')) return statement
    const catalog = this.catalog!
    const session = this.session(connection)
    const read = (): FollowUp => {
      const after = session.changeLog?.upTo ?? 0
      return {
        text: log.read,
        values: [after],
        done: (rows) => {
          this.record(connection, (rows && log.changesOf(rows, after, catalog)) ?? unloggedChanges(plan))
          // Unless the write changed the schema: the log is set up again, from the count then.
          if (rows?.length && session.changeLog?.generation === this.generation)
            session.changeLog.upTo = Number(rows.at(-1)![5])
        },
      }
    }
    return {
      ...statement,
      writes: true,
      succeeded: (rows, command) => [...statement.succeeded(rows, command), read()],
      failed: () => [...statement.failed(), read()],
    }
  }

  /** Files `ROLE_QUERY`'s answer; nothing when it failed (the role stays unknown, and the next write asks again), or
   *  the schema changed since it was asked (`generation`). */
  private roleAnswered(connection: object, rows: Rows | undefined, generation: number): void {
    const answer = rows?.[0]?.[0]
    if (!answer || generation !== this.generation) return
    const { role, access } = accessAnswered(answer)
    this.session(connection).roleAnswered(role)
    if (access) this.access.set(role, access)
  }

  /** Whether `plan`'s widened `RETURNING` gives the same answer as the write alone, run as its connection's role: the
   *  role may `SELECT` what it adds (the whole table for an upsert's `xmax` before Postgres 18), and row level security
   *  doesn't filter it, unless the write has a `RETURNING` of its own, filtered the same. */
  private widens(plan: WritePlan, connection: object): boolean {
    const role = this.session(connection).role()
    const access = role === null ? undefined : this.access.get(role)?.get(plan.table.id)
    if (!access) return false
    const readable = access.readable === 'table' || (access.readable === 'columns' && !plan.images.includes('inserted'))
    return readable && (!access.rowSecurity || plan.hadReturning)
  }

  /** Learns what its connection's role sees of the tables, right after `statement`, when that isn't known yet. */
  private learningAccess(connection: object, statement: Statement): Statement {
    const session = this.engine.session
    if (!session) return statement
    return {
      ...statement,
      succeeded: (rows, command) => {
        const followUps = statement.succeeded(rows, command)
        const role = this.session(connection).role()
        if (role === null || this.access.has(role)) return followUps
        const { generation } = this
        return [...followUps, { text: session.access, values: [], done: (rows) => this.learnAccess(rows, generation) }]
      },
    }
  }

  /** Files `ACCESS_QUERY`'s answer under the role it ran as; nothing when it failed (the next statement asks again), or
   *  the schema changed since it was asked (`generation`). */
  private learnAccess(rows: Rows | undefined, generation: number): void {
    const answer = rows?.[0]?.[0]
    if (!answer || generation !== this.generation) return
    const { role, access } = accessAnswered(answer)
    if (access) this.access.set(role, access)
  }

  /** A `COMMIT`: when its transaction changed tables the catalog can't name, queries of ours name them first. `chain`:
   *  the next transaction starts once it succeeds (a `COMMIT AND CHAIN` that fails ends without one). */
  private commit(connection: object, text: string, chain = false): Statement {
    let locked: string[] | undefined
    const session = this.session(connection)
    const queries =
      this.engine.session && session.hasUnnamed()
        ? namingQueries(this.engine.session, (tables) => (locked = tables))
        : undefined
    return {
      ...this.statement(connection, text, 0, () => []),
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
  private inOwnTransaction(connection: object, text: string, plan: Plan & { kind: 'unknownWrite' }): Statement {
    let locked: string[] | undefined
    const statement = this.statement(connection, text, 0, () => {
      const changes = this.changesOf(plan, connection)
      return locked ? named(changes, locked) : changes
    })
    return {
      ...statement,
      beforeCommit: {
        queries: namingQueries(this.engine.session!, (tables) => (locked = tables)),
        ownTransaction: true,
      },
    }
  }

  private read(
    plan: Plan & { kind: 'read' },
    text: string,
    values: readonly unknown[],
    connection: object,
    live: LiveQuery | undefined,
    sharing: Sharing | undefined,
  ): Statement {
    const session = this.session(connection)
    const keepsSession = !plan.role && !session.isOpen()
    // A read outside `.live()` is sent as written.
    if (!live)
      return {
        ...this.statement(connection, text, 0, () => this.changesOf(plan, connection)),
        keepsSession,
        unwatched: true,
      }
    const key =
      sharing && !sharing.reservation && plan.shareable
        ? this.shareKey(text, values, session, sharing.rowForm)
        : undefined
    const { shared } = this.host()
    const joined = key ? shared.join(key, live) : undefined
    if (joined) return { ...this.statement(connection, text, 0, () => []), joined, keepsSession }
    const reservation = sharing?.reservation
    const watched = reservation?.read ?? this.watched(plan.shape, text, values, live, session)
    const lead = reservation
      ? this.reservedLead(reservation, session)
      : key === undefined
        ? undefined
        : shared.lead(key, watched, connection)
    return {
      text: plan.liveText ?? text,
      ...(plan.liveText && plan.liveValues ? { values: plan.liveValues.map((i) => values[i]) } : {}),
      hiddenColumns: plan.liveText ? plan.shape.hiddenColumns.length : 0,
      returnsRows: true,
      succeeded: (hiddenRows) => {
        this.sessionChanged(this.session(connection), plan)
        const rows = plan.liveText && hiddenRows && hiddenRows.length <= PRECISION_BUDGET ? hiddenRows : undefined
        return this.resolve(watched, plan.shape, rows, text, values, session)
      },
      failed: () => {
        if (reservation) reservation.failed()
        else {
          watched.drop()
          lead?.failed()
        }
        this.statementFailed(connection)
        return []
      },
      leads: lead !== undefined,
      answered: (result, copy) => lead?.answered(result, copy),
      keepsSession,
    }
  }

  /** A statement of a `.live()` query the parser can't read: watched as reading every table, so that any committed
   *  write refetches it. It isn't announced as a write as well: its own change would refetch it, again and again. */
  private readOfAnything(
    connection: object,
    text: string,
    plan: Plan & { kind: 'unknownWrite' },
    live: LiveQuery,
  ): Statement {
    const watched = this.watched(READS_EVERYTHING, '', [], live, undefined)
    return {
      text,
      hiddenColumns: 0,
      returnsRows: true,
      succeeded: () => {
        this.sessionChanged(this.session(connection), plan)
        watched.resolve(undefined)
        return []
      },
      failed: () => {
        watched.drop()
        this.statementFailed(connection)
        return []
      },
      leads: false,
      answered: () => {},
    }
  }

  /** The lead of a read reserved before it had a connection, once it runs on `session`: none on a connection answering
   *  otherwise, or once the schema changed, and the reads that joined it run their own. */
  private reservedLead(reservation: Reservation, session: ConnectionSession): Reservation['lead'] | undefined {
    if (session.answersAsOthers() && reservation.generation === this.generation) return reservation.lead
    reservation.lead.failed()
    return undefined
  }

  /** A live read `live` watches, filed in the router; `session`: of the connection it runs on, once known. */
  private watched(
    shape: ReadShape,
    text: string,
    values: readonly unknown[],
    live: LiveQuery,
    session: ConnectionSession | undefined,
  ): WatchedRead {
    const operandsKey = this.operandsKey(shape, text, values, session)
    const operands = !shape.operandQuery ? [] : operandsKey ? this.knownOperands.get(operandsKey) : undefined
    const read = new WatchedRead(shape, values, operands, this.host().router, this.watchTables(shape))
    read.watch(live)
    return read
  }

  /** Gives a read its result once the queries of ours it needs answered: the state of its tally, and its operands'
   *  values unless known. Returns those queries, for the driver to run. */
  private resolve(
    watched: WatchedRead,
    shape: ReadShape,
    rows: Rows | undefined,
    text: string,
    values: readonly unknown[],
    session: ConnectionSession,
  ): FollowUp[] {
    // Inside a transaction, a query of ours failing would fail the caller's transaction.
    if (session.isOpen()) {
      watched.resolve(rows)
      return []
    }
    const followUps: FollowUp[] = []
    const ask = (query: { text: string; params: number[] }) =>
      new Promise<Rows | undefined>((done) =>
        followUps.push({ text: query.text, values: query.params.map((i) => values[i]), done }),
      )
    const { state, operandQuery } = shape
    const stateRows = rows && state && !(state.onlyWhenEmpty && rows.length > 0) ? ask(state) : undefined
    const operandRows = operandQuery && watched.read.operands === undefined ? ask(operandQuery) : undefined
    if (followUps.length === 0) watched.resolve(rows)
    else {
      const operandsKey = this.operandsKey(shape, text, values, session)
      void this.resolveWhenAnswered(watched, shape, rows, stateRows, operandRows, operandsKey)
    }
    return followUps
  }

  private async resolveWhenAnswered(
    watched: WatchedRead,
    shape: ReadShape,
    rows: Rows | undefined,
    stateRows: Promise<Rows | undefined> | undefined,
    operandRows: Promise<Rows | undefined> | undefined,
    operandsKey: string | undefined,
  ): Promise<void> {
    const { generation } = this
    const [state, operandRow] = await Promise.all([stateRows, operandRows?.then((r) => r?.[0])])
    // Not answered, or not as asked: they stay unknown, and any change to the tables counts.
    const operands = operandRow && operandValues(shape.operands, operandRow)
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
  private operandsKey(
    shape: ReadShape,
    text: string,
    values: readonly unknown[],
    session: ConnectionSession | undefined,
  ): string | undefined {
    if ((session && !session.answersAsOthers()) || shape.operandQuery?.perConnection) return undefined
    const valuesKey = keyOfValues(values)
    return valuesKey === undefined ? undefined : `${valuesKey}\0${text}`
  }

  /** What makes two live reads return the same rows (`SharedReads`); `undefined` when they may not: in a transaction,
   *  or on a connection whose settings may differ from how sessions start (`session`, once known). */
  private shareKey(
    text: string,
    values: readonly unknown[],
    session: ConnectionSession | undefined,
    rowForm: string,
  ): string | undefined {
    if (session && (session.isOpen() || !session.answersAsOthers())) return undefined
    const valuesKey = keyOfValues(values)
    return valuesKey === undefined ? undefined : `${this.generation}\0${rowForm}\0${valuesKey}\0${text}`
  }

  /** `kept`: what the statement may have changed when it failed on SQLite (`keptChanges()`). */
  private statement(
    connection: object,
    text: string,
    hiddenColumns: number,
    changesOf: (rows: (string | null)[][] | undefined) => Change[],
    kept: () => Change[] = () => [],
  ): Statement {
    return {
      text,
      hiddenColumns,
      returnsRows: true,
      succeeded: (rows) => {
        this.record(connection, changesOf(rows))
        return []
      },
      failed: () => {
        this.statementFailed(connection, kept)
        return []
      },
      leads: false,
      answered: () => {},
    }
  }

  /** Records `changes` on `connection`, each also as a change to the tables its table's rows are rows of too
   *  (`Table.ancestors`), or may be (`Table.descendants`), by the columns of the same names. */
  private record(connection: object, changes: Change[]): void {
    const catalog = this.catalog
    const session = this.session(connection)
    // Without a catalog, a schema change just forgot it: it changed any table.
    if (!catalog) return session.record(changes)
    const recorded: Change[] = []
    for (const change of changes) {
      recorded.push(change)
      const table = catalog.tables.get(change.table)
      if (!table) continue
      for (const id of table.ancestors) recorded.push({ ...change, table: id })
      for (const id of table.descendants) recorded.push({ ...change, table: id })
    }
    session.record(recorded)
  }

  private statementFailed(connection: object, kept: () => Change[] = () => []): void {
    if (this.engine.failureAbortsTransaction) this.session(connection).failed()
    else this.record(connection, kept())
  }

  /** What a statement that failed on SQLite may still have changed: what the statements before the one that failed in
   *  a text did, and the rows a statement changed before its conflict when an `OR FAIL` kept them. Any other failure
   *  undid the statement (`undoneByFailure`). */
  private keptChanges(plan: Plan, connection: object, inText = false): Change[] {
    if (plan.kind === 'several') return plan.plans.flatMap((p) => this.keptChanges(p, connection, true))
    const writes = plan.kind === 'logged' || plan.kind === 'write' || plan.kind === 'unknownWrite'
    const undone = !inText && 'undoneByFailure' in plan
    return writes && !undone ? this.changesOf(plan, connection) : []
  }

  /** Changes of a statement that isn't a single captured write; applies transaction statements and role changes. */
  private changesOf(plan: Plan, connection: object): Change[] {
    const session = this.session(connection)
    this.sessionChanged(session, plan)
    switch (plan.kind) {
      case 'transaction':
        transition(session, plan.action, plan.savepoint, plan.chain === true)
        return []
      case 'unknownWrite':
        if (!plan.schemaChange) return unknownChanges(plan.tables)
        this.forgetSchema()
        session.schemaChanged()
        return [SCHEMA_CHANGE]
      case 'write':
        return unknownChanges(ofRows(tablesChangedBy([[plan.table.id, undefined]], this.catalog!)))
      case 'logged':
        return unknownChanges(plan.also)
      case 'several':
        // Applied in order, after the whole text succeeded.
        return plan.plans.flatMap((p) => {
          const changes = this.changesOf(p, connection)
          this.record(connection, changes)
          return []
        })
      default:
        return []
    }
  }

  /** `plan`, sent with images of the rows it writes, and the rows it will write as they are before it when the driver
   *  sends `readsFirst`; a delete with the rows of the cascades a live read here reads (`WritePlan.cascades`). */
  private widenedWrite(connection: object, plan: WritePlan, values: readonly unknown[]): Statement {
    const cascades = plan.cascades ? this.cascadesRead(plan.cascades.of, connection) : []
    const inReturning = plan.cascades?.at === undefined ? [] : cascades
    let before: Rows | undefined
    let cascaded: unknown[][][] | undefined
    const sent = {
      ...this.statement(
        connection,
        withColumns(plan, inReturning),
        plan.images.length + inReturning.length,
        (rows) => {
          // An array of images for each row deleted, in the columns past the write's own images.
          if (rows && inReturning.length > 0)
            cascaded = inReturning.map((_, i) => rows.flatMap((row) => JSON.parse(row[plan.images.length + i] ?? '[]')))
          return this.changesOfWrite(plan, rows, before, cascaded && { of: cascades, rows: cascaded })
        },
        () => this.keptChanges(plan, connection),
      ),
      ...(plan.params && { values: plan.params.map((i) => values[i]) }),
      returnsRows: plan.hadReturning,
      ...(plan.positional && { positional: bound(plan.positional, values) }),
    }
    if (plan.readsFirst) {
      const { text, params } = plan.readsFirst
      const readsFirst = { text, values: params.map((i) => values[i]), done: (rows?: Rows) => void (before = rows) }
      return { ...sent, readsFirst }
    }
    if (cascades.length === inReturning.length) return sent
    return { ...sent, readsFirst: cascadesFirst(cascades, values, (images) => (cascaded = images)) }
  }

  /** Of `cascades`, those to read: a live read here reads their table or one past it, and the connection's role reads
   *  their rows unfiltered, as the cascades before them, which they're read through. */
  private cascadesRead(cascades: Cascade[], connection: object): Cascade[] {
    const role = this.session(connection).role()
    const access = role === null ? undefined : this.access.get(role)
    const { router } = this.host()
    return cascades.flatMap((cascade) => {
      const seen = access?.get(cascade.table.id)
      if (!seen?.readable || seen.rowSecurity || !cascade.reach.some((table) => router.watches(table))) return []
      return [cascade, ...this.cascadesRead(cascade.next, connection)]
    })
  }

  /** `before`: what `readsFirst` read, when the driver sent it; `cascaded`: the images of the rows of each cascade
   *  read, when they were. */
  private changesOfWrite(
    plan: WritePlan,
    rows: Rows | undefined,
    before: Rows | undefined,
    cascaded?: { of: Cascade[]; rows: unknown[][][] },
  ): Change[] {
    const whole = () => unknownChanges(ofRows(tablesChangedBy([[plan.table.id, undefined]], this.catalog!)))
    if (!rows || rows.length > PRECISION_BUDGET || (before?.length ?? 0) > PRECISION_BUDGET) return whole()
    // An upsert's `RETURNING` doesn't tell an inserted row from an updated one: the rows it conflicted with do.
    if (plan.readsFirst && plan.statement === 'insert' && !before) return whole()
    const changes = before ? pairedChanges(plan, rows, before) : this.returnedChanges(plan, rows)
    // A write that changed no row fired no row trigger and no foreign key action.
    if (plan.alsoWritesPerRow && rows.length === 0) return changes
    const read = cascaded && cascaded.rows.flat().length <= PRECISION_BUDGET ? cascaded : undefined
    if (!read) return [...changes, ...cascadedDeletes(plan, changes), ...unknownChanges(plan.alsoWrites)]
    return [...changes, ...cascadeChanges(plan.cascades!, read), ...cascadedDeletes(plan, changes, read.of)]
  }

  /** The changes of a write whose `RETURNING` gives all it knows of its rows. */
  private returnedChanges(plan: WritePlan, rows: Rows): Change[] {
    const changes: Change[] = []
    for (const row of rows) {
      const image = (which: WritePlan['images'][number]) => row[plan.images.indexOf(which)]
      const now = imageOf(image('new'), plan.table)
      const old = imageOf(image('old'), plan.table)
      // An upsert's `old` is all `NULL` when it inserted.
      const inserted =
        image('inserted') === 'true' ||
        (old !== undefined && plan.table.primaryKey.length > 0 && old[plan.table.primaryKey[0]!] === null)
      if (plan.statement === 'delete') changes.push({ table: plan.table.id, kind: 'delete', old: old! })
      else if ((plan.statement === 'insert' && plan.assigned.length === 0) || inserted)
        changes.push({ table: plan.table.id, kind: 'insert', new: now! })
      else changes.push({ table: plan.table.id, kind: 'update', old: old ?? assumedOld(now!, plan), new: now! })
    }
    return changes
  }

  private announce(changes: Change[]): void {
    const host = this.host()
    route(host.router, changes)
    this.feedOf(host).publish(changes)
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

  /** After a statement that succeeded on `session`: how it changed its role and settings. */
  private sessionChanged(session: ConnectionSession, plan: Plan): void {
    const { role, settings } = sessionChangeOf(plan)
    if (role) session.roleChanged(role)
    if (settings) session.settingsChanged(settings)
  }

  /** `host`'s feed, once the catalog named the database. */
  private feedOf(host: Host): ChangeFeed {
    host.feed ??= new ChangeFeed(this.transport, this.database!, (changes) => this.changedRemotely(host, changes))
    return host.feed
  }

  /** Changes another host committed: a schema change makes this one load the catalog again too. */
  private changedRemotely(host: Host, changes: Change[]): void {
    if (changes.some((change) => change.kind === 'schema')) this.forgetSchema()
    route(host.router, changes)
  }

  /** What unqualified names on `session` resolve against; `undefined` when unknown. */
  private searchPathOf(session: ConnectionSession): readonly string[] | undefined {
    const searchPath = session.searchPath()
    if (searchPath === 'unknown') return undefined
    return searchPath === 'default' ? this.catalog!.defaultSearchPath : searchPath
  }

  /** `text`'s plan, once `isReady()`, for a session with `searchPath`. */
  private planOf(text: string, searchPath: readonly string[] | undefined): Plan {
    const key = `${searchPath === undefined ? '?' : JSON.stringify(searchPath)}\0${text}`
    let plan = this.plans.get(key)
    if (!plan) {
      if (this.plans.size >= MAX_PLANS) this.plans.clear()
      plan = this.engine.plan(text, this.catalog!, searchPath)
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

  private loaded(catalog: Catalog): void {
    this.catalog = catalog
    this.login ??= this.catalog.role
    this.access.set(this.catalog.role, this.catalog.access)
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

  /** Listens to the other servers' changes to the tables `shape` reads (`ChangeFeed.watch()`): a row's change goes to
   *  its table only, a change to any row of any table to `*`. */
  private watchTables(shape: ReadShape): Promise<void> | undefined {
    const { aliases, alsoReads } = shape
    const tables =
      alsoReads === 'all' ? this.catalog!.tables.keys() : [...aliases.map((alias) => alias.table.id), ...alsoReads]
    return this.feedOf(this.host()).watch(['*', ...tables])
  }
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
  for (const key of keys) {
    for (const change of changes) {
      if (change.kind !== 'delete') continue
      const old = { [key.column!]: change.old[key.parentColumn!] ?? null }
      deletes.push({ table: key.table, kind: 'delete', old, several: true })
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
      for (const image of read.rows[at]!) {
        const old = rowOf(table.columns.map((c, i) => [c.name, (image as unknown[])[i] ?? null]))
        if (write === 'delete') changes.push({ table: table.id, kind: 'delete', old })
        else {
          const { [key.column!]: _, ...kept } = old
          changes.push({
            table: table.id,
            kind: 'update',
            old,
            new: key.onDelete === 'n' ? { ...kept, [key.column!]: null } : kept,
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
  const at = plan.cascades!.at!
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
      done(rows && cascades.map((_, i) => rows.filter((r) => Number(r[0]) === i).map((r) => JSON.parse(r[1]!)))),
  }
}

/** `positional` with the app's `values` its texts take. */
function bound(positional: NonNullable<WritePlan['positional']>, values: readonly unknown[]): Statement['positional'] {
  const { text, params, keys, names } = positional
  const of = (params: number[]) => params.map((i) => values[i])
  return { text, values: of(params), keys, ...(names && { names: { text: names.text, values: of(names.params) } }) }
}

/** Queries naming the tables a transaction changed, for `Statement.beforeCommit`: `named` gets them. */
function namingQueries(session: NonNullable<Engine['session']>, named: (tables: string[]) => void): FollowUp[] {
  return [
    // Its deferred triggers fire now: the tables they write are locked before the locks are read.
    { text: session.immediate, values: [], done: () => {} },
    { text: session.locked, values: [], done: (rows) => rows && named(rows.map((row) => row[0]!)) },
  ]
}

function readsOrWritesRows(plan: Plan): boolean {
  return plan.kind === 'read' || plan.kind === 'write' || (plan.kind === 'unknownWrite' && !plan.schemaChange)
}

/** Whether `plan` changes rows of tables the catalog can't name: its transaction then reads its locks before it
 *  commits, and one sent on its own runs in a transaction of ours. */
function isUnnamed(plan: Plan): boolean {
  return plan.kind === 'unknownWrite' && plan.tables === 'unnamed'
}

/** Changes to any row of each of `tables`: of the tables the transaction locked, once known, for `'unnamed'`. */
/** The changes of a write whose rows in the change log weren't read: any row of the tables it may change. */
function unloggedChanges(plan: Plan): Change[] {
  if (plan.kind === 'several') return plan.plans.flatMap(unloggedChanges)
  return plan.kind === 'logged' || plan.kind === 'unknownWrite' ? unknownChanges(plan.tables) : []
}

function unknownChanges(tables: ChangedTables): Change[] {
  if (tables === 'unnamed') return [UNNAMED]
  if (tables === 'all') return [{ table: '*', kind: 'unknown' }]
  return [...tables].map((table) => ({ table, kind: 'unknown' }))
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
    const old = imageOf(image, table)!
    olds.set(keyOf(old), [...(olds.get(keyOf(old)) ?? []), old])
  }
  const changes: Change[] = rows.map((row): Change => {
    const now = imageOf(row[plan.images.indexOf('new')], table)!
    const old = key.length > 0 ? olds.get(keyOf(now))?.pop() : undefined
    return old ? { table: table.id, kind: 'update', old, new: now } : { table: table.id, kind: 'insert', new: now }
  })
  for (const old of [...olds.values()].flat()) changes.push({ table: table.id, kind: 'delete', old })
  return changes
}

/** The row before an `UPDATE`, as far as Postgres < 18 tells: the columns it didn't assign kept their value, but for
 *  generated ones; none did when a trigger may change any. */
function assumedOld(now: Row, { table, assigned }: WritePlan): Row {
  if (table.updateChangesOtherColumns) return {}
  const kept = table.columns.filter((c) => !c.generated && !assigned.includes(c.name))
  return Object.fromEntries(kept.map((c) => [c.name, now[c.name]!]))
}

/** Applies a transaction statement that succeeded to `session`. */
function transition(
  session: ConnectionSession,
  action: TransactionAction,
  savepoint: string | undefined,
  chain: boolean,
) {
  switch (action) {
    case 'begin':
      return session.begin()
    case 'commit':
      return session.commit(chain)
    case 'rollback':
      return session.rollback(chain)
    case 'savepoint':
      return session.savepoint(savepoint!)
    case 'release':
      return session.release(savepoint!)
    case 'rollbackTo':
      return session.rollbackTo(savepoint!)
  }
}

/** How a statement changes its session's role and settings. */
function sessionChangeOf(plan: Plan): { role?: RoleChange; settings?: SettingsChange } {
  switch (plan.kind) {
    case 'read':
    case 'session':
    case 'unknownWrite':
      return plan
    default:
      return {}
  }
}

/** A statement that may set its session's `search_path`, if only until its transaction ends. */
function changesPath(plan: Plan): boolean {
  if (plan.kind === 'several') return plan.plans.some(changesPath)
  const { settings } = sessionChangeOf(plan)
  return settings !== undefined && (settings.searchPath !== undefined || settings.scope === 'reset')
}

/** `plan` with how its `set_config()` calls change its session, from the values they're given (`Plan.setConfigs`). */
function withSessionSet(plan: Plan, values: readonly unknown[]): Plan {
  // Several statements in one text take no parameters.
  if (plan.kind === 'several') return { ...plan, plans: plan.plans.map((p) => withSessionSet(p, [])) }
  if (plan.kind !== 'unknownWrite' || !plan.setConfigs) return plan
  const { role, settings } = setConfigsChange(plan.setConfigs, values)
  return { ...(role && { role }), ...plan, settings: plan.settings ?? settings }
}
