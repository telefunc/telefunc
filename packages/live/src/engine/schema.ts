export { Schema }
export type { Loaded }

import { accessAnswered, withTemporary, type Catalog, type RoleAccess } from '../core/catalog.js'
import type { Rows } from '../core/vocabulary.js'
import { assert } from '../util/assert.js'
import type { ConnectionSession } from './connection.js'
import { ofUnknownSchema } from './decide.js'
import type { Engine } from './engine.js'
import type { Plan } from './plan.js'
import { changesPath, withSessionSet } from './planEffects.js'
import type { FollowUp, Sql } from './statement.js'

const MAX_PLANS = 10_000

/** The catalog a statement is planned with, and its generation (`Schema.generation`). */
type Loaded = { catalog: Catalog; generation: number }

/** What is known of a database's schema until it changes: its catalog, how each text is planned with it, and what each
 *  role sees of its tables. */
class Schema {
  /** How many times the catalog was forgotten: what was learned of a forgotten one is dropped. */
  generation = 0
  /** The role the catalog was first loaded as, which every connection starts as. */
  login: string | undefined
  /** The `search_path` sessions start with, as the catalog tells it; `undefined` when it was loaded on a connection
   *  whose settings differed. */
  defaultSearchPath: readonly string[] | undefined
  private readonly engine: Engine
  private catalog: Catalog | undefined
  /** The schema changed since `catalog` loaded. */
  private isOutdated = false
  private plans = new Map<string, Plan>()
  /** What each role sees, by role name: learned by a query run as that role. */
  private access = new Map<string, RoleAccess>()

  constructor(engine: Engine) {
    this.engine = engine
  }

  /** Whether a statement can be planned. */
  isLoaded(): boolean {
    return this.catalog !== undefined && !this.isOutdated
  }

  /** The catalog a statement is planned with: an outdated one in a transaction, or for a statement whose text came
   *  later. */
  loaded(): Loaded {
    assert(this.catalog)
    return { catalog: this.catalog, generation: this.generation }
  }

  /** `asSessionsStart`: `catalog` was loaded on a connection with the settings sessions start with, its `search_path`
   *  theirs. */
  load(catalog: Catalog, asSessionsStart: boolean): void {
    this.catalog = catalog
    this.isOutdated = false
    this.plans = new Map()
    this.defaultSearchPath = undefined
    if (asSessionsStart) this.defaultSearchPath = catalog.defaultSearchPath
    this.login ??= catalog.role
    this.access.set(catalog.role, { tables: catalog.access, schemas: catalog.schemas })
  }

  /** The schema changed: the tables may be others, and each role's access is learned again. */
  forget(): void {
    this.isOutdated = true
    this.generation++
    this.access = new Map()
  }

  /** The schema isn't the one of `generation`, without a statement telling so: forgotten once, however many find out. */
  outdated(generation: number): void {
    if (generation === this.generation) this.forget()
  }

  /** `text`'s plan for a session with `searchPath`, and the temporary tables `temporary` it may name. */
  planOf(text: string, searchPath: readonly string[] | undefined, temporary: readonly string[] = []): Plan {
    let key = `${keyOfPath(searchPath)}\0${text}`
    if (temporary.length > 0) key += `\0${JSON.stringify(temporary)}`
    let plan = this.plans.get(key)
    if (!plan) {
      if (this.plans.size >= MAX_PLANS) this.plans.clear()
      plan = this.planned(text, searchPath, temporary)
      this.plans.set(key, plan)
    }
    return plan
  }

  private planned(text: string, searchPath: readonly string[] | undefined, temporary: readonly string[]): Plan {
    const { catalog } = this.loaded()
    if (temporary.length === 0) return this.engine.plan(text, catalog, searchPath)
    const plan = this.engine.plan(text, withTemporary(catalog, temporary), searchPath)
    // Another session's temporary table of that name has other rows.
    if (plan.kind === 'read') return { ...plan, shareable: false }
    return plan
  }

  /** The plan of a statement `session` runs. */
  planFor(session: ConnectionSession, { text, values }: Sql): Plan {
    const searchPath = this.searchPathOf(session)
    const temporary = [...session.temporary()].filter((name) => text.toLowerCase().includes(name.toLowerCase()))
    let plan = withSessionSet(this.planOf(text, searchPath, temporary), values)
    // The text's other statements may name tables by a `search_path` it changes.
    if (searchPath !== undefined && changesPath(plan))
      plan = withSessionSet(this.planOf(text, undefined, temporary), values)
    // A function of SQLite writes nothing by itself.
    if (this.differsFor(session)) return ofUnknownSchema(plan, { readsMayWrite: this.engine.session !== undefined })
    return plan
  }

  /** Whether the open transaction of `session` may see another schema than the catalog's: it changed the schema, or the
   *  schema changed since. Loading a catalog in it would tell the others of a schema only it sees, and on Postgres could
   *  deadlock with what waits for its locks, or fail after a statement that failed. */
  private differsFor(session: ConnectionSession): boolean {
    if (!session.isOpen()) return false
    if (!this.isLoaded() || session.hasChangedSchema()) return true
    return session.changeLog !== undefined && session.changeLog.generation !== this.generation
  }

  /** What unqualified names on `session` resolve against; `undefined` when unknown. Postgres skips the schemas of a
   *  `search_path` its role may not use: unknown, until what the role may use is, unless it names one schema (a name
   *  not in it then names no table). */
  private searchPathOf(session: ConnectionSession): readonly string[] | undefined {
    const searchPath = session.searchPath()
    if (searchPath === 'unknown') return undefined
    if (searchPath === 'default') return this.defaultSearchPath
    if (searchPath.length <= 1) return searchPath
    const usable = this.accessOf(session)?.schemas
    return usable && searchPath.filter((schema) => usable.has(schema))
  }

  /** What the role `session` runs as sees; `undefined` when it, or its role, isn't known. */
  accessOf(session: ConnectionSession): RoleAccess | undefined {
    const role = session.role()
    if (role === null) return undefined
    return this.access.get(role)
  }

  /** A query of ours asking the connection's role, and what it sees unless known: one round trip. */
  roleQuery(session: ConnectionSession): FollowUp {
    const known = JSON.stringify([...this.access.keys()])
    const { generation } = this
    return {
      text: this.sessionQueries().role,
      values: [known],
      done: (rows) => {
        // Unanswered, the role stays unknown, and the next write asks again.
        const role = this.learnAccess(rows, generation)
        if (role !== undefined) session.roleAnswered(role)
      },
    }
  }

  /** A query of ours learning what the connection's role sees of the tables, when that isn't known yet (Postgres). */
  accessToLearn(session: ConnectionSession): FollowUp[] {
    const role = session.role()
    if (!this.engine.session || role === null || this.access.has(role)) return []
    const { generation } = this
    return [{ text: this.engine.session.access, values: [], done: (rows) => this.learnAccess(rows, generation) }]
  }

  /** The queries of the engine's sessions, which a statement is planned to ask only on an engine that has them. */
  sessionQueries(): NonNullable<Engine['session']> {
    assert(this.engine.session)
    return this.engine.session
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
}

function keyOfPath(searchPath: readonly string[] | undefined): string {
  if (searchPath === undefined) return '?'
  return JSON.stringify(searchPath)
}
