export { LiveDatabase }
export type { LiveOptions }

import type { BroadcastTransport } from 'telefunc'
import type { Rows } from '../core/vocabulary.js'
import { assert } from '../util/assert.js'
import { ConnectionSession, type Pool, type SessionOwner } from './connection.js'
import { decide, type Decision } from './decide.js'
import type { Engine } from './engine.js'
import { Hosts } from './hosts.js'
import { currentQuery, withoutCurrentQuery, type LiveQuery } from './liveQuery.js'
import { LiveReads, type Reservation, type Sharing } from './liveReads.js'
import { plansOf, type Plan } from './plan.js'
import { changesPath, holdsTransitions, readsOrWritesRows, withSessionSet, writesRows } from './planEffects.js'
import { Recorder } from './recorder.js'
import { Schema } from './schema.js'
import type { Joined } from './sharedReads.js'
import type { AppStatement, Sql } from './statement.js'
import { Writes } from './writes.js'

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
    // On Postgres, only its own transaction sees the change until it commits (`Hosts.announce()`).
    forgetSchema: () => {
      if (!this.engine.session) this.schema.forget()
    },
    login: () => this.schema.login ?? null,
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

  /** `ready()` on a driver that answers at once, before each statement on `connection`: sets up its change log for the
   *  loaded catalog through `exec`, once per connection and catalog, again after a setup that failed. */
  readySync(
    connection: object,
    { query, exec }: { query: (text: string) => string; exec: (text: string) => void },
  ): void {
    if (!this.isReady()) {
      // An engine answering at once loads its catalog at once.
      assert(this.engine.loadCatalogSync)
      this.schema.load(this.engine.loadCatalogSync(query), true)
    }
    const log = this.engine.changeLog
    const session = this.session(connection)
    const { catalog, generation } = this.schema.loaded()
    if (!log || session.changeLog?.generation === generation) return
    const count = Number(query(log.count))
    for (const statement of log.setup(catalog, JSON.parse(query(log.triggers)))) exec(statement)
    session.changeLog = { generation, upTo: count }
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
    return independent ? statements : undefined
  }

  /** The statements of `text`, once `isReady()`, when running them one by one in one transaction on `connection` does
   *  what `text` does: writes Postgres runs as one (none begins or ends one, or changes the schema). As written in a
   *  transaction that failed, which may be over. */
  stepsOn(connection: object, text: string): string[] | undefined {
    return this.session(connection).hasFailed() ? undefined : this.splitWhen(runsAsOne, text)
  }

  private splitWhen(splits: (plan: Plan) => boolean, text: string): string[] | undefined {
    return splits(this.planOf(text)) ? this.engine.split?.(text) : undefined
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

  /** The statements run on a copy of the database here: `catchUp()` brings it to what other servers committed so far. */
  readsCopy(catchUp: () => Promise<void>): void {
    this.hosts.catchUp = catchUp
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
    return plan.kind === 'read' ? this.reads.reserve(plan, { text, values }, live, rowForm) : undefined
  }

  /** For a statement whose text is known only once it was sent (a postgres.js template with helpers): until then, the
   *  current `.live()` query counts as changed by any write. */
  statementWithTextLater(connection: object): { sent(text: string, values: readonly unknown[]): AppStatement } {
    const live = currentQuery()
    const anything = live && this.reads.anyRead(live)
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
      logged: this.engine.changeLog !== undefined,
      access: this.schema.accessOf(session),
    })
    // Planned on its connection, it reads no more as the read reserved before it had one.
    if (decision.kind !== 'read') sharing?.reservation?.failed()
    return this.decided(decision, session, sql, { live, sharing })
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

/** Whether a text planned as `plan` holds writes among transaction statements (`LiveDatabase.split()`). */
function splitsTransaction(plan: Plan): boolean {
  return holdsTransitions(plan) && plansOf(plan).some(writesRows)
}

/** Whether a text planned as `plan` holds writes Postgres runs as one transaction (`LiveDatabase.stepsOn()`). */
function runsAsOne(plan: Plan): boolean {
  if (plan.kind !== 'several' || !plan.plans.some(writesRows)) return false
  return plan.plans.every((p) => readsOrWritesRows(p) || p.kind === 'session' || p.kind === 'none')
}
