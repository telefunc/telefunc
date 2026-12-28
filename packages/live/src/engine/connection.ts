export { ConnectionSession, named }
export type { SessionOwner, Pool }

import type { SnapshotPer } from '../core/catalog.js'
import { coarsen, PRECISION_BUDGET, UNNAMED, type Change } from '../core/vocabulary.js'
import { assert } from '../util/assert.js'
import type { ChangeLog } from './engine.js'
import type { RoleChange, SearchPath, SettingsChange } from './sessionSettings.js'
import type { Snapshot } from './snapshot.js'

/** What a session tells the database it belongs to. */
type SessionOwner = {
  /** Changes that committed; `generation`: of the oldest schema one was planned with. */
  announce(changes: Change[], generation: number): void
  /** The connection's statements changed the schema, or rolled a change of it back. */
  forgetSchema(): void
  /** The role the catalog was loaded as, which every connection starts as; `null` before it loaded. */
  login(): string | null
  /** What the snapshots of the database's transactions are taken for, unless a statement sets it. */
  snapshotPer(): SnapshotPer
  /** An open transaction takes the snapshot its statements see. */
  takeSnapshot(): Snapshot
}

/** A connection's change log (`Engine.openChangeLog()`), opened for the catalog of `generation`. */
type OpenedLog = { generation: number; log: ChangeLog }

/** A connection's role before any statement changed it. */
const LOGIN = Symbol('login')

/** What a session's statements set, as far as they tell: `role`, the role they run as (`null`: unknown), its
 *  `searchPath`, what the snapshots of its next transactions are taken for, whether any other setting may differ from
 *  how sessions start (`diverged`), and the names of the `temporary` tables they created, those dropped since included. */
type Settings = {
  readonly role: string | null | typeof LOGIN
  readonly searchPath: SearchPath
  readonly snapshotPer: SnapshotPer | 'default'
  readonly diverged: boolean
  readonly temporary: ReadonlySet<string>
}

/** The settings a session starts with. */
const START: Settings = {
  role: LOGIN,
  searchPath: 'default',
  snapshotPer: 'default',
  diverged: false,
  temporary: new Set(),
}

/** Settings a text that failed may have changed. */
const UNTOLD = { role: null, searchPath: 'unknown', snapshotPer: 'default', diverged: true } as const

/** The connections of a pool: how many of them have settings that differ for good from how sessions start, and
 *  whether they all may (`always`): a statement changed how sessions start, or one changed the settings of a connection
 *  the capture can't tell apart from the others. */
type Pool = { diverged: number; always: boolean }

/** A part of a transaction: the changes made before its first savepoint, or after a savepoint and before the next
 *  one, `generation` of the oldest schema one was planned with, and what to call when they're undone (`readMade()`). */
type Part = { changes: Change[]; generation: number; undone: (() => void)[] }

/** A savepoint: the changes made after it, and the settings as they were when it was set, which a `ROLLBACK TO
 *  SAVEPOINT` restores. A `RELEASE` keeps both the changes and the settings. */
type Savepoint = Part & { name: string; settings: Settings; local: Partial<Settings> }

/** What a text that failed may have done (`ConnectionSession.failedMidway()`). */
type FailedText = { changes: Change[]; generation: number; committed: boolean; setsSession: boolean }

type OpenTransaction = Part & {
  savepoints: Savepoint[]
  /** A statement failed (Postgres): `COMMIT` will roll back, unless a `ROLLBACK TO SAVEPOINT` recovers it. Or it's
   *  over, ended inside the text that failed (`failedMidway()`). */
  failed: boolean
  /** A `SAVEPOINT` outside a transaction began it (SQLite): releasing that savepoint commits it. */
  savepointBegan: boolean
  /** The settings as the transaction will commit them, and those set `LOCAL` until it ends. */
  settings: Settings
  local: Partial<Settings>
  /** It changed the schema: rolled back, the catalog loaded since is wrong. */
  changedSchema: boolean
  snapshotPer: SnapshotPer | 'default'
  /** The one its statements see, once its first took it. */
  snapshot: Snapshot | undefined
}

/**
 * One connection's session, as its statements told: its open transaction, whose changes it holds until it commits and
 * drops when it rolls back, the role its statements run as, and its change log (SQLite). A statement
 * naming a role sets it once Postgres confirmed it: the statement succeeded, and its transaction committed. `SET LOCAL`
 * lasts until the transaction ends, and a transaction rolled back undoes the `SET`s it ran.
 *
 * Past `PRECISION_BUDGET` changes, a statement's changes count as changes to any row of their tables, and so do a
 * transaction's since its latest savepoint, which a `ROLLBACK TO SAVEPOINT` still drops whole: a part only gets rows
 * while it's the latest, so a transaction holds the rows of at most that many changes.
 */
class ConnectionSession {
  /** The connection's change log, once opened. */
  changeLog: OpenedLog | undefined
  /** The settings committed on the connection. */
  private committed: { settings: Settings } = { settings: START }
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

  /** Both sessions are the same connection's: what one commits, the other's statements run with. */
  sharesConnection(session: ConnectionSession): void {
    this.committed = session.committed
  }

  /** The connection closed, and a new one takes its place: its transaction rolled back, its settings are gone. */
  replaced(): void {
    this.rollback()
    this.commitSettings(START)
  }

  /** The connection closed: its settings are no longer among its pool's. */
  ended(): void {
    if (this.pool?.connection === 'own' && this.committed.settings.diverged) this.pool.of.diverged--
    this.pool = undefined
  }

  /** Called for each statement that may read, before it's sent: the first of a transaction takes its snapshot. */
  usesSnapshot(): void {
    const { transaction } = this
    if (!transaction || transaction.snapshot) return
    let { snapshotPer } = transaction
    if (snapshotPer === 'default') snapshotPer = this.owner.snapshotPer()
    if (snapshotPer === 'transaction') transaction.snapshot = this.owner.takeSnapshot()
  }

  /** The snapshot the open transaction took for all its statements. */
  snapshot(): Snapshot | undefined {
    return this.transaction?.snapshot
  }

  isOpen(): boolean {
    return this.transaction !== undefined
  }

  /** The connection opened its change log. Undoing the part of the transaction it was opened in undoes its triggers: it
   *  is then opened again, before the next statement. */
  logOpened(changeLog: OpenedLog): void {
    this.changeLog = changeLog
    if (!this.transaction) return
    latestPartOf(this.transaction).undone.push(() => {
      this.changeLog = undefined
    })
  }

  /** A read ran in the open transaction: once it changed rows, which the read may have returned, `undone` is called
   *  when the part of the transaction the read ran in is undone. */
  readMade(undone: () => void): void {
    const transaction = this.transaction
    if (!transaction || partsOf(transaction).every((part) => part.changes.length === 0)) return
    latestPartOf(transaction).undone.push(undone)
  }

  /** The role the connection's statements run as now; `null` when unknown. */
  role(): string | null {
    const { role } = this.current()
    if (role !== LOGIN) return role
    if (this.inherits()) return null
    return this.owner.login()
  }

  /** The `search_path` the connection's statements run with. One as sessions start is unknown under another role than
   *  the one they start as: it may name the role's own schema (`$user`), or schemas only some roles may use; and on a
   *  connection of a pool whose connections all may have other settings (`Pool.always`). */
  searchPath(): SearchPath {
    const { role, searchPath } = this.current()
    if (searchPath !== 'default') return searchPath
    if (this.inherits()) return 'unknown'
    if (role !== LOGIN && role !== this.owner.login()) return 'unknown'
    return 'default'
  }

  /** The temporary tables the connection created: their names mean them alone. */
  temporary(): ReadonlySet<string> {
    return this.current().temporary
  }

  /** Whether the connection's settings may differ from how sessions start: until its transaction ends, or for good. */
  diverged(): 'no' | 'transaction' | 'persistent' {
    if (this.committed.settings.diverged) return 'persistent'
    if (this.transaction && this.current().diverged) return 'transaction'
    return 'no'
  }

  /** Whether what the connection's own statements didn't set may differ from how the catalog's connection started
   *  (`Pool.always`). */
  private inherits(): boolean {
    return this.pool !== undefined && this.pool.of.always
  }

  /** Whether a read on the connection answers as on any connection of the database whose settings no statement
   *  changed. */
  answersAsOthers(): boolean {
    return this.diverged() === 'no' && !this.pool?.of.always
  }

  /** `generation`: of the schema the statement was planned with. */
  record(changes: Change[], generation: number): void {
    if (changes.length === 0) return
    const transaction = this.running()
    if (!transaction) {
      let committed = changes
      if (changes.length > PRECISION_BUDGET) committed = coarsen(changes)
      this.owner.announce(committed, generation)
      return
    }
    const parts = partsOf(transaction)
    const latest = latestPartOf(transaction)
    latest.generation = Math.min(latest.generation, generation)
    if (parts.reduce((count, part) => count + part.changes.length, changes.length) > PRECISION_BUDGET)
      latest.changes = coarsen(latest.changes.concat(changes))
    else for (const change of changes) latest.changes.push(change)
  }

  /** A statement failed in the transaction (Postgres): its `COMMIT` then rolls back. */
  failed(): void {
    if (this.transaction) this.transaction.failed = true
  }

  hasFailed(): boolean {
    return this.transaction?.failed ?? false
  }

  /** A text failed after doing some of what it does, which isn't told (Postgres). It may have `committed` its `changes`
   *  and those the transaction made before, or set the savepoint a later `ROLLBACK TO` goes back to, which keeps
   *  them. */
  failedMidway({ changes, generation, committed, setsSession }: FailedText): void {
    const transaction = (this.transaction ??= this.opened(undefined))
    for (const savepoint of transaction.savepoints.splice(0)) join(transaction, savepoint)
    join(transaction, { changes, generation, undone: [] })
    if (committed) this.owner.announce(transaction.changes, transaction.generation)
    if (setsSession) {
      const settings = { ...UNTOLD, temporary: this.temporary() }
      this.commitSettings(settings)
      transaction.settings = settings
      transaction.local = {}
    }
    transaction.failed = true
  }

  /** The transaction a statement that succeeded ran in: Postgres runs none in one that failed, which was over. */
  private running(): OpenTransaction | undefined {
    if (this.hasFailed()) this.end('rollback', false)
    return this.transaction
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

  hasChangedSchema(): boolean {
    return this.transaction?.changedSchema ?? false
  }

  /** A statement changed the schema. */
  schemaChanged(): void {
    this.owner.forgetSchema()
    if (this.transaction) this.transaction.changedSchema = true
  }

  /** A `BEGIN` in a transaction does nothing. */
  begin(snapshotPer: SnapshotPer | 'default' = this.committed.settings.snapshotPer): void {
    this.transaction = this.running() ?? { ...this.opened(undefined), snapshotPer }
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
    transaction.savepoints.push({ name, ...emptyPart(), settings, local })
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
    for (const part of released) join(before, part)
  }

  /** Undoes what was done since the savepoint, which stays. One a text that failed set isn't known: what was done
   *  since isn't told apart, and stays (`failedMidway()`). */
  rollbackTo(name: string): void {
    const { transaction } = this
    if (!transaction) return
    transaction.failed = false
    const index = transaction.savepoints.findLastIndex((s) => s.name === name)
    if (index === -1) return
    for (const part of transaction.savepoints.splice(index + 1)) undo(part)
    const savepoint = transaction.savepoints[index]
    assert(savepoint)
    undo(savepoint)
    Object.assign(savepoint, emptyPart())
    transaction.settings = savepoint.settings
    transaction.local = savepoint.local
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
    if (change.kind !== 'set') this.setForGood({ role: null })
    else if (change.local) this.setLocal({ role: change.role })
    else this.setForGood({ role: change.role })
  }

  /** What `SELECT current_user` answered: the role the connection runs as until a statement changes it, or its
   *  transaction ends. */
  roleAnswered(role: string): void {
    const transaction = this.running()
    if (transaction) transaction.local = { ...transaction.local, role }
    else this.commitSettings({ ...this.committed.settings, role })
  }

  /** After a statement creating a temporary table succeeded; `untilCommit`: it's dropped when its transaction ends. */
  temporaryCreated(name: string, untilCommit: boolean): void {
    const temporary = new Set([...this.temporary(), name])
    if (untilCommit) this.setLocal({ temporary })
    else this.setForGood({ temporary })
  }

  /** After a statement changing other settings succeeded. */
  settingsChanged({ scope, searchPath, snapshotPer }: SettingsChange): void {
    const set = { diverged: true, ...(searchPath && { searchPath }) }
    switch (scope) {
      case 'local':
        this.setLocal(set)
        if (snapshotPer && this.transaction) this.transaction.snapshotPer = snapshotPer
        return
      case 'start':
        if (this.pool) this.pool.of.always = true
        this.setForGood(set)
        return
      case 'session':
        this.setForGood({ ...set, ...(snapshotPer && { snapshotPer }) })
        return
      case 'reset':
        this.setForGood({ diverged: false, searchPath: 'default', snapshotPer: 'default' })
        if (this.transaction) this.transaction.local = {}
    }
  }

  /** `SET LOCAL` outside a transaction does nothing. */
  private setLocal(set: Partial<Settings>): void {
    const transaction = this.running()
    if (transaction) transaction.local = { ...transaction.local, ...set }
  }

  /** A setting set for good replaces its value set `LOCAL`. */
  private setForGood(set: Partial<Settings>): void {
    const transaction = this.running()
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
      else if (next.diverged) pool.of.diverged++
      else pool.of.diverged--
    }
    this.committed.settings = next
  }

  private current(): Settings {
    const transaction = this.transaction
    if (!transaction) return this.committed.settings
    return { ...transaction.settings, ...transaction.local }
  }

  private end(action: 'commit' | 'rollback', chain: boolean): void {
    const transaction = this.transaction
    this.transaction = undefined
    transaction?.snapshot?.release()
    if (transaction) {
      let ended = action
      if (transaction.failed) ended = 'rollback'
      if (transaction.changedSchema && ended === 'rollback') this.owner.forgetSchema()
      if (ended === 'commit') {
        this.commitSettings(transaction.settings)
        const parts = partsOf(transaction)
        const generation = Math.min(...parts.map((part) => part.generation))
        this.owner.announce(
          parts.flatMap((part) => part.changes),
          generation,
        )
      } else for (const part of partsOf(transaction)) undo(part)
    }
    if (chain) this.begin(transaction?.snapshotPer)
  }

  /** A transaction begun by `BEGIN`, or by a `SAVEPOINT` named `savepoint`. */
  private opened(savepoint: string | undefined): OpenTransaction {
    const { settings } = this.committed
    const savepoints: Savepoint[] = []
    if (savepoint !== undefined) savepoints.push({ name: savepoint, ...emptyPart(), settings, local: {} })
    return {
      ...emptyPart(),
      savepoints,
      failed: false,
      savepointBegan: savepoint !== undefined,
      settings,
      local: {},
      changedSchema: false,
      snapshotPer: settings.snapshotPer,
      snapshot: undefined,
    }
  }
}

function emptyPart(): Part {
  return { changes: [], generation: Number.POSITIVE_INFINITY, undone: [] }
}

/** `part`, right after `before`, is no longer told apart from it. */
function join(before: Part, part: Part): void {
  before.changes = before.changes.concat(part.changes)
  before.generation = Math.min(before.generation, part.generation)
  for (const undone of part.undone) before.undone.push(undone)
}

/** What `part` did is undone: the reads made in it are told (`ConnectionSession.readMade()`). */
function undo(part: Part): void {
  for (const undone of part.undone.splice(0)) undone()
}

/** `transaction`'s changes, before its first savepoint and after each. */
function partsOf(transaction: OpenTransaction): Part[] {
  return [transaction, ...transaction.savepoints]
}

function latestPartOf(transaction: OpenTransaction): Part {
  return transaction.savepoints.at(-1) ?? transaction
}

/** `changes`, with the tables its transaction locked (`locked`) for `UNNAMED`: every row of each may have
 *  changed. */
function named(changes: Change[], locked: string[]): Change[] {
  if (!changes.includes(UNNAMED)) return changes
  const lockedChanges = locked.map((table): Change => ({ table, kind: 'unknown' }))
  return [...changes.filter((change) => change !== UNNAMED), ...lockedChanges]
}
