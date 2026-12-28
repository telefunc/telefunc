export { LiveDatabase }
export type { LiveOptions }

import type { BroadcastTransport } from 'telefunc'
import { SCHEMA_CHANGE, type Rows } from '../core/vocabulary.js'
import { assert } from '../util/assert.js'
import { ConnectionSession, type Pool, type SessionOwner } from './connection.js'
import { decide, type Decision } from './decide.js'
import type { Engine, SyncConnection } from './engine.js'
import { Hosts } from './hosts.js'
import { currentQuery, markRowsRead, withoutCurrentQuery, type LiveQuery } from './liveQuery.js'
import { LiveReads, type Reservation, type Sharing } from './liveReads.js'
import { plansOf, type Plan, type WritePlan } from './plan.js'
import { changesPath, holdsTransitions, readsOrWritesRows, withSessionSet, writesRows } from './planEffects.js'
import { Recorder } from './recorder.js'
import { Schema } from './schema.js'
import type { Joined } from './sharedReads.js'
import type { AppStatement, Sql } from './statement.js'
import { Writes } from './writes.js'

type LiveOptions = {
  /** Carries changes to the other servers.
   *  @default the installed Broadcast backend: Redis once installed, Cloudflare's on Workers, else this process
   *  @see https://telefunc.com/live */
  transport?: BroadcastTransport
  /** The name the database's changes go to the other servers under. Set it when several databases with the same
   *  tables share one transport, for example a D1 database per tenant, and give it the same on every server that writes
   *  the database.
   *  @default the database's own: its name on Postgres, its file's path on SQLite, `main` on D1; a database in memory
   *  has one of its own
   *  @see https://telefunc.com/live */
  name?: string
}

/** How a statement is planned (`statementFor()`): `live`, the `.live()` query it runs in. */
type Planning = { rewrite: boolean; live: LiveQuery | undefined; sharing: Sharing | undefined }

/** One database whose statements a driver sends through here: which rows each read returns and each write changes is
 *  known, and a committed change tells the `.live()` queries it changes, on this server and the others. */
class LiveDatabase {
  private readonly engine: Engine
  private readonly schema: Schema
  private readonly hosts: Hosts
  private readonly reads: LiveReads
  private readonly writes: Writes
  /** Each connection's session, as its statements told. */
  private readonly sessions = new WeakMap<object, ConnectionSession>()
  /** The pools of the connections `pooled()` told. */
  private readonly pools = new WeakMap<object, Pool>()
  private readonly owner: SessionOwner = {
    announce: (changes, generation) => this.hosts.announce(changes, generation),
    login: () => this.schema.login ?? null,
    snapshotPer: () => this.schema.loaded().catalog.snapshotPer,
    takeSnapshot: () => this.hosts.takeSnapshot(),
  }

  constructor({ transport, name }: LiveOptions, engine: Engine) {
    this.engine = engine
    this.schema = new Schema(engine)
    // The app's name for the database, or its own. One no other process opens is a channel of its own: another one in
    // this process is another database.
    const ownName = () => (!engine.inProcess && this.schema.loaded().catalog.database) || undefined
    let channel = name
    this.hosts = new Hosts(this.schema, transport, () => (channel ??= ownName() ?? `in-process ${crypto.randomUUID()}`))
    const recorder = new Recorder(engine, this.schema)
    this.reads = new LiveReads(engine, this.schema, this.hosts, recorder)
    this.writes = new Writes(engine, this.schema, this.hosts, recorder)
  }

  /** Whether `statementFor()` can run: the schema is loaded. */
  isReady(): boolean {
    return this.schema.isLoaded()
  }

  /** Loads what `statementFor()` needs, unless loaded; `rows` runs our catalog query on `connection`, about to be used,
   *  or, with `awaitsPool`, on the first connection its pool gives. */
  async ready(
    connection: object,
    rows: (text: string, values: unknown[]) => Promise<Rows>,
    awaitsPool = false,
  ): Promise<void> {
    const query = async (text: string) => {
      const [row] = await rows(text, [])
      const value = row?.[0]
      assert(typeof value === 'string')
      return value
    }
    // A transaction loads none (`Schema.differsFor()`).
    while (!this.isReady() && !(this.engine.session && this.session(connection).isOpen())) {
      const host = this.hosts.current()
      const { generation } = this.schema
      let loading = host.loadingCatalog
      // One waiting for a connection of its pool may wait for this one's.
      if (loading?.generation !== generation || (loading.awaitsPool && !awaitsPool)) {
        const asSessionsStart = this.session(connection).answersAsOthers()
        const catalog = withoutCurrentQuery(() => this.engine.loadCatalog(query))
        loading = { generation, catalog, asSessionsStart, awaitsPool }
        host.loadingCatalog = loading
      }
      try {
        const catalog = await loading.catalog
        // Unless the schema changed while it loaded: it may be from before the change, and loads again.
        if (generation === this.schema.generation && !this.isReady()) this.schema.load(catalog, loading.asSessionsStart)
      } finally {
        // A failure fails the statement waiting for it; the next one tries again.
        if (host.loadingCatalog === loading) host.loadingCatalog = undefined
      }
    }
  }

  /** `ready()` on a driver that answers at once, before each statement on `connection`: opens its change log for the
   *  loaded catalog, once per connection and catalog, again after an opening that failed. `ours` runs our statements. */
  readySync(connection: object, ours: SyncConnection): void {
    const session = this.session(connection)
    if (this.seesOwnSchema(session)) return
    if (!this.isReady()) {
      // An engine answering at once loads its catalog at once.
      assert(this.engine.loadCatalogSync)
      this.schema.load(this.engine.loadCatalogSync(ours.value), true)
    }
    if (!this.engine.openChangeLog) return
    const { catalog, generation } = this.schema.loaded()
    if (session.changeLog?.generation === generation) return
    const log = this.engine.openChangeLog(ours, catalog)
    if (log) session.logOpened({ generation, log })
    else this.loadChangedSchema(connection, ours)
  }

  /** Whether the open transaction of `session` sees a schema no other connection's next statement does: it changed the
   *  schema, or reads a snapshot from before a change, which the log it has is for (`Schema.differsFor()`). */
  private seesOwnSchema(session: ConnectionSession): boolean {
    if (!session.isOpen()) return false
    if (session.hasChangedSchema()) return true
    const { changeLog } = session
    return changeLog !== undefined && changeLog.generation !== this.schema.generation && !changeLog.log.isOutdated()
  }

  /** After `readySync()`, before a write on `connection`: ends its change log for one that `changesSchema`, and opens it
   *  again once another connection changed the schema. */
  readyToWrite(connection: object, ours: SyncConnection, { changesSchema }: { changesSchema: boolean }): void {
    const session = this.session(connection)
    if (changesSchema) {
      session.changeLog?.log.close()
      session.changeLog = undefined
    } else if (!this.schemaChangedElsewhere(connection, ours)) session.changeLog?.log.clear()
  }

  /** Whether another connection changed the schema since the change log of `connection` was opened, which then is
   *  opened again. */
  schemaChangedElsewhere(connection: object, ours: SyncConnection): boolean {
    if (!this.session(connection).changeLog?.log.isOutdated()) return false
    this.loadChangedSchema(connection, ours)
    return true
  }

  /** Whether the change log of `connection` was opened again: a rollback had ended it, or another connection changed the
   *  schema since. */
  logReopened(connection: object, ours: SyncConnection): boolean {
    const session = this.session(connection)
    if (session.changeLog) return this.schemaChangedElsewhere(connection, ours)
    this.readySync(connection, ours)
    return session.changeLog !== undefined
  }

  /** Another connection changed the schema since the catalog loaded: tells the reads, loads it again, and opens the change
   *  log of `connection` for it. */
  private loadChangedSchema(connection: object, ours: SyncConnection): void {
    this.hosts.announce([SCHEMA_CHANGE], this.schema.generation)
    this.readySync(connection, ours)
  }

  /** The statements of `text`, once `isReady()`, when running them one by one does what `text` does: `independent`,
   *  each on any connection (they read or write rows only, and leave the role and `search_path`); `transaction`, writes
   *  among transaction statements, each write's changes going to the savepoint it was made in. */
  split(text: string, as: 'independent' | 'transaction'): string[] | undefined {
    if (as === 'transaction') return this.splitWhen(splitsTransaction, text)
    // Each planned alone, as it is then sent.
    const statements = this.engine.split?.(text)
    const independent = statements?.every((statement) => {
      const alone = this.planOf(statement)
      return readsOrWritesRows(alone) && !changesPath(withSessionSet(alone, []))
    })
    if (!independent) return undefined
    return statements
  }

  /** The statements of `text`, once `isReady()`, when running them one by one in one transaction on `connection` does
   *  what `text` does: writes Postgres runs as one (none begins or ends one, or changes the schema). As written in a
   *  transaction that failed, which may be over. */
  stepsOn(connection: object, text: string): string[] | undefined {
    if (this.session(connection).hasFailed()) return undefined
    return this.splitWhen(runsAsOne, text)
  }

  private splitWhen(splits: (plan: Plan) => boolean, text: string): string[] | undefined {
    if (!splits(this.planOf(text))) return undefined
    return this.engine.split?.(text)
  }

  private planOf(text: string): Plan {
    return this.schema.planOf(text, this.schema.defaultSearchPath)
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

  private poolOf(pool: object): Pool {
    let state = this.pools.get(pool)
    if (!state) {
      state = { diverged: 0, always: false }
      this.pools.set(pool, state)
    }
    return state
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
    const plan = this.planOf(text)
    if (plan.kind !== 'read') return undefined
    return this.reads.reserve(plan, { text, values }, live, rowForm)
  }

  /** For a statement whose text is known only once it was sent (a postgres.js template with helpers): until then, the
   *  current `.live()` query counts as changed by any write. */
  statementWithTextLater(connection: object): { sent(text: string, values: readonly unknown[]): AppStatement } {
    const live = currentQuery()
    const session = this.session(connection)
    const anything = live && this.reads.anyRead(live, session)
    session.usesSnapshot()
    markRowsRead()
    return {
      sent: (text, values) => {
        const statement = this.planned(connection, { text, values }, { rewrite: false, live, sharing: undefined })
        // What committed while it ran is judged now; the statement's own read takes over.
        anything?.resolve(undefined)
        anything?.drop()
        return statement
      },
    }
  }

  private planned(connection: object, sql: Sql, { rewrite, live, sharing }: Planning): AppStatement {
    const session = this.session(connection)
    const plan = this.schema.planFor(session, sql)
    // A read planned after it on its connection runs after it: it doesn't join a read running before it.
    if (plan.kind !== 'read' || plan.role) this.hosts.current().shared.stopJoining(session)
    const decision = decide(plan, session, {
      rewrite,
      live,
      asksSession: this.engine.session !== undefined,
      logged: this.engine.openChangeLog !== undefined,
      access: this.schema.accessOf(session),
    })
    // Planned on its connection, it reads no more as the read reserved before it had one.
    if (decision.kind !== 'read') sharing?.reservation?.failed()
    const statement = this.decided(decision, session, sql, { live, sharing })
    // Added outside the app: every read is told once this write commits, and made again with the schema as it is now.
    if (plan.kind === 'write' && assignsUnknownColumn(plan)) this.schema.outdated(this.schema.generation)
    if (this.engine.session && statement.text !== sql.text) {
      const { generation } = this.schema
      const sendsAgain = !session.isOpen()
      const unknownName = () => {
        this.schema.outdated(generation)
        return sendsAgain
      }
      statement.adds = { own: sql.text, unknownName }
    }
    // `BEGIN`, `SET` and the like take none.
    if (plan.kind !== 'transaction' && plan.kind !== 'session') session.usesSnapshot()
    if (readsOrWritesRows(plan)) markRowsRead()
    return statement
  }

  private decided(
    decision: Decision,
    session: ConnectionSession,
    sql: Sql,
    { live, sharing }: Pick<Planning, 'live' | 'sharing'>,
  ): AppStatement {
    switch (decision.kind) {
      case 'read':
        if (!live) return this.reads.unwatched(session, sql.text, decision.plan)
        return this.reads.read(session, decision, sql, { live, sharing })
      case 'readOfAnything':
        return this.reads.readOfAnything(session, sql.text, decision.plan, decision.live)
      case 'widenedWrite':
        return this.writes.widened(session, decision.plan, sql.values)
      case 'commit':
        return this.writes.commit(session, sql.text, decision.chain)
      case 'ownTransaction':
        return this.writes.inOwnTransaction(session, sql.text, decision.plan)
      case 'asWritten':
        return this.writes.asWritten(session, sql.text, decision)
    }
  }
}

/** Whether a write assigns a column its table doesn't have in the catalog. */
function assignsUnknownColumn({ table, assigned }: WritePlan): boolean {
  return assigned.some((name) => !table.column.has(name))
}

/** Whether a text planned as `plan` holds writes among transaction statements (`LiveDatabase.split()`). */
function splitsTransaction(plan: Plan): boolean {
  return holdsTransitions(plan) && plansOf(plan).some(writesRows)
}

/** The kinds of statements that may be among writes run as one, besides reads and writes. */
const RUN_AS_ONE = new Set<Plan['kind']>(['session', 'none', 'temporaryTable'])

/** Whether a text planned as `plan` holds writes Postgres runs as one transaction (`LiveDatabase.stepsOn()`). */
function runsAsOne(plan: Plan): boolean {
  if (plan.kind !== 'several' || !plan.plans.some(writesRows)) return false
  return plan.plans.every((p) => readsOrWritesRows(p) || RUN_AS_ONE.has(p.kind))
}
