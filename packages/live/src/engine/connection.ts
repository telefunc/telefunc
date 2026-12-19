export { ConnectionSession, named }
export type { SessionOwner }

import { coarsen, PRECISION_BUDGET, UNNAMED, type Change } from '../core/vocabulary.js'
import type { RoleChange } from './plan.js'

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

/** What a session's statements set, as far as they tell: `role`, the role they run as (`null`: unknown). */
type Settings = { readonly role: string | null | typeof LOGIN }

/** A part of a transaction's changes: those made before its first savepoint, or after a savepoint and before the
 *  next one. */
type Part = { changes: Change[] }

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
  private settings: Settings
  private transaction: OpenTransaction | undefined
  private readonly owner: SessionOwner

  constructor(owner: SessionOwner) {
    this.settings = { role: LOGIN }
    this.owner = owner
  }

  isOpen(): boolean {
    return this.transaction !== undefined
  }

  /** The role the connection's statements run as now; `null` when unknown. */
  role(): string | null {
    const { role } = this.current()
    return role === LOGIN ? this.owner.login() : role
  }

  record(changes: Change[]): void {
    if (changes.length === 0) return
    const transaction = this.transaction
    if (!transaction) return this.owner.announce(changes.length > PRECISION_BUDGET ? coarsen(changes) : changes)
    const parts = partsOf(transaction)
    const latest = parts.at(-1)!
    latest.changes.push(...changes)
    if (parts.reduce((count, part) => count + part.changes.length, 0) > PRECISION_BUDGET)
      latest.changes = coarsen(latest.changes)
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
    transaction.savepoints.push({ name, changes: [], settings, local })
  }

  /** Keeps what was done since the savepoint, with what was done before it. */
  release(name: string): void {
    const transaction = this.transaction
    const index = transaction?.savepoints.findLastIndex((s) => s.name === name) ?? -1
    if (!transaction || index === -1) return
    if (index === 0 && transaction.savepointBegan) return this.commit()
    const released = transaction.savepoints.splice(index).map((part) => part.changes)
    const before = transaction.savepoints[index - 1] ?? transaction
    before.changes = before.changes.concat(...released)
  }

  /** Undoes what was done since the savepoint, which stays. */
  rollbackTo(name: string): void {
    const transaction = this.transaction
    const index = transaction?.savepoints.findLastIndex((s) => s.name === name) ?? -1
    if (!transaction || index === -1) return
    transaction.savepoints.length = index + 1
    const savepoint = transaction.savepoints[index]!
    savepoint.changes = []
    transaction.settings = savepoint.settings
    transaction.local = savepoint.local
    transaction.failed = false
  }

  /** After a statement, for a driver that tells whether the connection is in a transaction (`open`): SQLite rolls one
   *  back by itself when some statements fail (`INSERT OR ROLLBACK`, a full disk), and a statement the parser can't
   *  read may begin or end one. `ended`: how it ended, if it did. */
  reconcile(open: boolean, ended: 'commit' | 'rollback'): void {
    if (open === this.isOpen()) return
    if (open) this.begin()
    else this.end(ended, false)
  }

  /** After a statement changing the role succeeded. `SET LOCAL` outside a transaction does nothing. */
  roleChanged(change: RoleChange): void {
    const role = change.kind === 'set' ? change.role : null
    const local = change.kind === 'set' && change.local
    const transaction = this.transaction
    if (!transaction) {
      if (!local) this.settings = { ...this.settings, role }
      return
    }
    if (local) transaction.local = { ...transaction.local, role }
    else {
      transaction.settings = { ...transaction.settings, role }
      const { role: _, ...rest } = transaction.local
      transaction.local = rest
    }
  }

  /** What `SELECT current_user` answered: the role the connection runs as until a statement changes it, or its
   *  transaction ends. */
  roleAnswered(role: string): void {
    const transaction = this.transaction
    if (transaction) transaction.local = { ...transaction.local, role }
    else this.settings = { ...this.settings, role }
  }

  private current(): Settings {
    const transaction = this.transaction
    return transaction ? { ...transaction.settings, ...transaction.local } : this.settings
  }

  private end(action: 'commit' | 'rollback', chain: boolean): void {
    const transaction = this.transaction
    this.transaction = undefined
    if (transaction) {
      const ended = transaction.failed ? 'rollback' : action
      if (transaction.changedSchema && ended === 'rollback') this.owner.forgetSchema()
      if (ended === 'commit') {
        this.settings = transaction.settings
        this.owner.announce(partsOf(transaction).flatMap((part) => part.changes))
      }
    }
    if (chain) this.begin()
  }

  /** A transaction begun by `BEGIN`, or by a `SAVEPOINT` named `savepoint`. */
  private opened(savepoint: string | undefined): OpenTransaction {
    const { settings } = this
    const savepoints = savepoint === undefined ? [] : [{ name: savepoint, changes: [], settings, local: {} }]
    return {
      changes: [],
      savepoints,
      failed: false,
      savepointBegan: savepoint !== undefined,
      settings,
      local: {},
      changedSchema: false,
    }
  }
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
