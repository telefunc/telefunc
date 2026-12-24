export { ConnectionSession, named }
export type { SessionOwner, Pool }

import { coarsen, PRECISION_BUDGET, UNNAMED, type Change } from '../core/vocabulary.js'
import { assert } from '../util/assert.js'
import type { RoleChange, SearchPath, SettingsChange } from './plan.js'

/** What a session tells the database it belongs to. */
type SessionOwner = {
  /** Changes that committed. */
  announce(changes: Change[]): void
  /** A transaction that changed the schema rolled back: the catalog loaded since is wrong. */
  forgetSchema(): void
  /** The role the catalog was loaded as, which every connection starts as; `null` before it loaded. */
  login(): string | null
}

/** A connection's role before any statement changed it. */
const LOGIN = Symbol('login')

/** What a session's statements set, as far as they tell: `role`, the role they run as (`null`: unknown), its
 *  `searchPath`, and whether any other setting may differ from how sessions start (`diverged`). */
type Settings = {
  readonly role: string | null | typeof LOGIN
  readonly searchPath: SearchPath
  readonly diverged: boolean
}

/** The settings a session starts with. */
const START: Settings = { role: LOGIN, searchPath: 'default', diverged: false }

/** What the sessions of one connection share (`holds()`): the settings committed on it, how many of them hold it, and
 *  whether one of those changed its settings: until they let go, another session's statement may run before or after
 *  a change, or what undoes it. */
type Committed = { settings: Settings; holders: number; unsettled: boolean }

/** The connections of a pool: how many of them have settings that differ for good from how sessions start, and
 *  whether they all may (`always`): a statement changed how sessions start, or one changed the settings of a connection
 *  the capture can't tell apart from the others. */
type Pool = { diverged: number; always: boolean }

/** A part of a transaction: the changes made before its first savepoint, or after a savepoint and before the next
 *  one, and what to call when they're undone (`readMade()`). */
type Part = { changes: Change[]; undone: (() => void)[] }

/** A savepoint: the changes made after it, and the settings as they were when it was set, which a `ROLLBACK TO
 *  SAVEPOINT` restores. A `RELEASE` keeps both the changes and the settings. */
type Savepoint = Part & { name: string; settings: Settings; local: Partial<Settings> }

type OpenTransaction = Part & {
  savepoints: Savepoint[]
  /** A statement failed: `COMMIT` will roll back, unless a `ROLLBACK TO SAVEPOINT` recovers it. */
  failed: boolean
  /** A `SAVEPOINT` outside a transaction began it (SQLite): releasing that savepoint commits it. */
  savepointBegan: boolean
  /** The settings as the transaction will commit them, and those set `LOCAL` until it ends. */
  settings: Settings
  local: Partial<Settings>
  /** It changed the schema: rolled back, the catalog loaded since is wrong. */
  changedSchema: boolean
}

/**
 * One connection's session, as its statements told: its open transaction, whose changes it holds until it commits and
 * drops when it rolls back, the role its statements run as, and how far its change log was read (SQLite). A statement
 * naming a role sets it once Postgres confirmed it: the statement succeeded, and its transaction committed. `SET LOCAL`
 * lasts until the transaction ends, and a transaction rolled back undoes the `SET`s it ran.
 *
 * Past `PRECISION_BUDGET` changes, a statement's changes count as changes to any row of their tables, and so do a
 * transaction's since its latest savepoint, which a `ROLLBACK TO SAVEPOINT` still drops whole: a part only gets rows
 * while it's the latest, so a transaction holds the rows of at most that many changes.
 */
class ConnectionSession {
  /** How far the connection's change log was read (`Engine.changeLog`): the count its rows were read up to, once set
   *  up for the catalog of `generation`. */
  changeLog: { generation: number; upTo: number } | undefined
  private committed: Committed = { settings: START, holders: 0, unsettled: false }
  private isHolder = false
  private transaction: OpenTransaction | undefined
  private readonly owner: SessionOwner
  /** The pool of the connection: its own, or any of the pool's (postgres.js, which doesn't tell which). */
  private pool: { of: Pool; connection: 'own' | 'any' } | undefined

  constructor(owner: SessionOwner) {
    this.owner = owner
  }

  joinPool(pool: Pool, connection: 'own' | 'any'): void {
    this.pool = { of: pool, connection }
  }

  /** Has the connection of `session` to itself until `letGo()`: what one commits, the other's statements run with. */
  holds(session: ConnectionSession): void {
    this.committed = session.committed
    this.committed.holders++
    this.isHolder = true
  }

  letGo(): void {
    if (!this.isHolder) return
    this.isHolder = false
    this.committed.holders--
    if (this.committed.holders === 0) this.committed.unsettled = false
  }

  /** The connection closed, and a new one takes its place: its transaction rolled back, its settings are gone. */
  replaced(): void {
    this.rollback()
    this.commitSettings(START)
    this.committed = { settings: START, holders: 0, unsettled: false }
  }

  /** Whether a statement's settings are those of a session that holds the connection now, or what it leaves. */
  private isUnsettled(): boolean {
    return this.committed.unsettled && !this.isHolder
  }

  /** The connection closed: its settings are no longer among its pool's. */
  ended(): void {
    if (this.pool?.connection === 'own' && this.committed.settings.diverged) this.pool.of.diverged--
    this.pool = undefined
  }

  isOpen(): boolean {
    return this.transaction !== undefined
  }

  /** A read ran in the open transaction: once it changed rows, which the read may have returned, `undone` is called
   *  when the part of the transaction the read ran in is undone. */
  readMade(undone: () => void): void {
    const transaction = this.transaction
    if (!transaction || partsOf(transaction).every((part) => part.changes.length === 0)) return
    const latest = transaction.savepoints.at(-1) ?? transaction
    latest.undone.push(undone)
  }

  /** The role the connection's statements run as now; `null` when unknown. */
  role(): string | null {
    if (this.isUnsettled()) return null
    const { role } = this.current()
    if (role !== LOGIN) return role
    return this.inherits() ? null : this.owner.login()
  }

  /** The `search_path` the connection's statements run with. One as sessions start is unknown under another role than
   *  the one they start as: it may name the role's own schema (`$user`), or schemas only some roles may use; and on a
   *  connection standing for any of its pool's, once a statement changed one's settings for good. */
  searchPath(): SearchPath {
    if (this.isUnsettled()) return 'unknown'
    const { role, searchPath } = this.current()
    if (searchPath !== 'default') return searchPath
    const asStarted = !this.inherits() && (role === LOGIN || role === this.owner.login())
    return asStarted ? 'default' : 'unknown'
  }

  /** Whether the connection's settings may differ from how sessions start: until its transaction ends, or for good. */
  diverged(): 'no' | 'transaction' | 'persistent' {
    if (this.committed.settings.diverged) return 'persistent'
    return this.transaction && this.current().diverged ? 'transaction' : 'no'
  }

  /** Whether the connection stands for any of its pool's, one of which a statement changed the settings of for good:
   *  what its own statements didn't set may be what that one did. */
  private inherits(): boolean {
    return this.pool?.connection === 'any' && this.pool.of.always
  }

  /** Whether a read on the connection answers as on any connection of the database whose settings no statement
   *  changed. */
  answersAsOthers(): boolean {
    return this.diverged() === 'no' && !this.pool?.of.always && !this.isUnsettled()
  }

  record(changes: Change[]): void {
    if (changes.length === 0) return
    const transaction = this.transaction
    if (!transaction) {
      this.owner.announce(changes.length > PRECISION_BUDGET ? coarsen(changes) : changes)
      return
    }
    const parts = partsOf(transaction)
    const latest = parts.at(-1)
    assert(latest)
    if (parts.reduce((count, part) => count + part.changes.length, changes.length) > PRECISION_BUDGET)
      latest.changes = coarsen(latest.changes.concat(changes))
    else for (const change of changes) latest.changes.push(change)
  }

  /** A statement failed in the transaction (Postgres): its `COMMIT` then rolls back. */
  failed(): void {
    if (this.transaction) this.transaction.failed = true
  }

  /** Whether the transaction, about to commit, holds changes to tables the catalog can't name. */
  hasUnnamed(): boolean {
    const transaction = this.transaction
    return (
      transaction !== undefined &&
      !transaction.failed &&
      partsOf(transaction).some((part) => part.changes.includes(UNNAMED))
    )
  }

  /** Names the tables the transaction changed without the catalog naming them: `locked`, right before it commits. */
  name(locked: string[]): void {
    if (this.transaction) for (const part of partsOf(this.transaction)) part.changes = named(part.changes, locked)
  }

  /** A statement in the transaction changed the schema. */
  schemaChanged(): void {
    if (this.transaction) this.transaction.changedSchema = true
  }

  /** A `BEGIN` in a transaction does nothing. */
  begin(): void {
    this.transaction ??= this.opened(undefined)
  }

  /** `chain`: the next transaction begins at once. A transaction a statement failed in rolls back. */
  commit(chain = false): void {
    this.end('commit', chain)
  }

  rollback(chain = false): void {
    this.end('rollback', chain)
  }

  savepoint(name: string): void {
    const transaction = this.transaction
    if (!transaction) {
      this.transaction = this.opened(name)
      return
    }
    const { settings, local } = transaction
    transaction.savepoints.push({ name, changes: [], undone: [], settings, local })
  }

  /** Keeps what was done since the savepoint, with what was done before it. */
  release(name: string): void {
    const transaction = this.transaction
    const index = transaction?.savepoints.findLastIndex((s) => s.name === name) ?? -1
    if (!transaction || index === -1) return
    if (index === 0 && transaction.savepointBegan) {
      this.commit()
      return
    }
    const released = transaction.savepoints.splice(index)
    const before = transaction.savepoints[index - 1] ?? transaction
    for (const part of released) {
      before.changes = before.changes.concat(part.changes)
      for (const undone of part.undone) before.undone.push(undone)
    }
  }

  /** Undoes what was done since the savepoint, which stays. */
  rollbackTo(name: string): void {
    const transaction = this.transaction
    const index = transaction?.savepoints.findLastIndex((s) => s.name === name) ?? -1
    if (!transaction || index === -1) return
    for (const part of transaction.savepoints.splice(index + 1)) undo(part)
    const savepoint = transaction.savepoints[index]
    assert(savepoint)
    undo(savepoint)
    savepoint.changes = []
    transaction.settings = savepoint.settings
    transaction.local = savepoint.local
    transaction.failed = false
    // The schema may be as before the savepoint again; the transaction rolled back would undo it all the same.
    if (transaction.changedSchema) this.owner.forgetSchema()
  }

  /** After a statement, for a driver that tells whether the connection is in a transaction (`open`): SQLite rolls one
   *  back by itself when some statements fail (`INSERT OR ROLLBACK`, a full disk), and a statement the parser can't
   *  read may begin or end one. `ended`: how it ended, if it did. */
  reconcile(open: boolean, ended: 'commit' | 'rollback'): void {
    if (open === this.isOpen()) return
    if (open) this.begin()
    else this.end(ended, false)
  }

  /** After a statement changing the role succeeded. */
  roleChanged(change: RoleChange): void {
    const role = change.kind === 'set' ? change.role : null
    if (change.kind === 'set' && change.local) this.setLocal({ role })
    else this.setForGood({ role })
  }

  /** What `SELECT current_user` answered: the role the connection runs as until a statement changes it, or its
   *  transaction ends. */
  roleAnswered(role: string): void {
    const transaction = this.transaction
    if (transaction) transaction.local = { ...transaction.local, role }
    else this.commitSettings({ ...this.committed.settings, role })
  }

  /** After a statement changing other settings succeeded. */
  settingsChanged({ scope, searchPath }: SettingsChange): void {
    const set = { diverged: true, ...(searchPath && { searchPath }) }
    switch (scope) {
      case 'local':
        this.setLocal(set)
        return
      case 'start':
        if (this.pool) this.pool.of.always = true
        this.setForGood(set)
        return
      case 'session':
        this.setForGood(set)
        return
      case 'reset':
        this.setForGood({ diverged: false, searchPath: 'default' })
        if (this.transaction) this.transaction.local = {}
    }
  }

  /** `SET LOCAL` outside a transaction does nothing. */
  private setLocal(set: Partial<Settings>): void {
    if (this.transaction) this.transaction.local = { ...this.transaction.local, ...set }
  }

  /** A setting set for good replaces its value set `LOCAL`. */
  private setForGood(set: Partial<Settings>): void {
    if (this.isHolder) this.committed.unsettled = true
    const transaction = this.transaction
    if (!transaction) {
      this.commitSettings({ ...this.committed.settings, ...set })
      return
    }
    transaction.settings = { ...transaction.settings, ...set }
    const local = { ...transaction.local }
    for (const key of Object.keys(set) as (keyof Settings)[]) delete local[key]
    transaction.local = local
  }

  /** The settings `next` commits, which its pool counts. */
  private commitSettings(next: Settings): void {
    const pool = this.pool
    if (pool && next.diverged !== this.committed.settings.diverged) {
      if (pool.connection === 'any') pool.of.always ||= next.diverged
      else pool.of.diverged += next.diverged ? 1 : -1
    }
    this.committed.settings = next
  }

  private current(): Settings {
    const transaction = this.transaction
    return transaction ? { ...transaction.settings, ...transaction.local } : this.committed.settings
  }

  private end(action: 'commit' | 'rollback', chain: boolean): void {
    const transaction = this.transaction
    this.transaction = undefined
    if (transaction) {
      const ended = transaction.failed ? 'rollback' : action
      if (transaction.changedSchema && ended === 'rollback') this.owner.forgetSchema()
      if (ended === 'commit') {
        this.commitSettings(transaction.settings)
        this.owner.announce(partsOf(transaction).flatMap((part) => part.changes))
      } else for (const part of partsOf(transaction)) undo(part)
    }
    if (chain) this.begin()
  }

  /** A transaction begun by `BEGIN`, or by a `SAVEPOINT` named `savepoint`. */
  private opened(savepoint: string | undefined): OpenTransaction {
    const { settings } = this.committed
    const savepoints =
      savepoint === undefined ? [] : [{ name: savepoint, changes: [], undone: [], settings, local: {} }]
    return {
      changes: [],
      undone: [],
      savepoints,
      failed: false,
      savepointBegan: savepoint !== undefined,
      settings,
      local: {},
      changedSchema: false,
    }
  }
}

/** What `part` did is undone: the reads made in it are told (`ConnectionSession.readMade()`). */
function undo(part: Part): void {
  for (const undone of part.undone.splice(0)) undone()
}

/** `transaction`'s changes, before its first savepoint and after each. */
function partsOf(transaction: OpenTransaction): Part[] {
  return [transaction, ...transaction.savepoints]
}

/** `changes`, with the tables its transaction locked (`locked`) for `UNNAMED`: every row of each may have
 *  changed. */
function named(changes: Change[], locked: string[]): Change[] {
  if (!changes.includes(UNNAMED)) return changes
  const lockedChanges = locked.map((table): Change => ({ table, kind: 'unknown' }))
  return [...changes.filter((change) => change !== UNNAMED), ...lockedChanges]
}
