export { planStatement }

import { writesOfCalls, type Catalog } from '../../../core/catalog.js'
import { names as namesOf, type Node } from '../../../core/tree.js'
import { assert } from '../../../util/assert.js'
import type { TableSet } from '../../../core/vocabulary.js'
import { ofRows, type Plan, type UnknownWritePlan } from '../../../engine/plan.js'
import { planRead, writesReached } from '../../../engine/planRead.js'
import { UNKNOWN_ROLE, type RoleChange, type SettingsChange } from '../../../engine/sessionSettings.js'
import { parseStatements } from '../sql.js'
import { planWrite } from './planWrite.js'
import { ANY_SETTINGS, roleChangeOf, sessionSetBy, setConfigsOf, settingsChangeOf, snapshotPerIn } from './settings.js'
import { createdTemporary, isOfTemporary } from './temporaryTables.js'
import { writtenTables, type Names } from './writtenTables.js'

/** Statements that change rows only, and can run in a transaction of ours. */
const DATA_STATEMENTS = new Set(['SelectStmt', 'InsertStmt', 'UpdateStmt', 'DeleteStmt', 'MergeStmt'])

/** Those, and the others that may hold a query without changing the schema. */
const QUERY_STATEMENTS = new Set([...DATA_STATEMENTS, 'CopyStmt', 'DeclareCursorStmt', 'ExplainStmt', 'PrepareStmt'])

/** What the text of a `DO` that commits on its way holds: a `COMMIT`, or a `CALL` of a procedure that does. */
const MAY_COMMIT = /commit|call/i

/** What a statement whose changes can't be told may have changed. */
const ANYTHING: Plan = {
  kind: 'unknownWrite',
  tables: 'all',
  schemaChange: true,
  settings: ANY_SETTINGS,
  role: UNKNOWN_ROLE,
  unread: true,
}

/** How what a statement calls may change its session. */
type SessionChange = { role?: RoleChange; settings?: SettingsChange }

function planStatement(text: string, catalog: Catalog, searchPath: readonly string[] | undefined): Plan {
  const names = { catalog, searchPath }
  const statements = parseStatements(text)
  // A statement the parser can't read may still run: the parser and the database can be of different versions. It may
  // have changed anything, a table, the schema or its session.
  if (!statements) return ANYTHING
  if (statements.length !== 1) return { kind: 'several', plans: statements.map((s) => planOne(s, undefined, names)) }
  const [statement] = statements
  assert(statement)
  return planOne(statement, text, names)
}

/** `text` is set when the statement is the whole text, so that it can be rewritten. */
function planOne(statement: Node, text: string | undefined, names: Names): Plan {
  const { catalog } = names
  // A statement's node has one key: its kind.
  const [[kind, node]] = Object.entries(statement) as [[string, Node]]
  // Without the catalog, which a schema change just before may have dropped: a driver's own `COMMIT` doesn't load it.
  if (kind === 'TransactionStmt') return planTransaction(node)
  const functions = catalog.calls(node)
  // A function of the app's whose body may set its session's settings (`Catalog.functionsSettingSession`), its role
  // among them, whatever it is declared to do. Only those the statement calls count: a trigger, a column default or a
  // row level security policy that switched the session's role would be a bug of the app, and counting them would
  // cost a round trip before every write after a write to a table with an `updated_at` trigger.
  const setsSession = functions.some((name) => catalog.functionsSettingSession.has(name))
  let ofCalls: SessionChange = {}
  if (setsSession) ofCalls = { role: UNKNOWN_ROLE, settings: ANY_SETTINGS }
  if (kind === 'CallStmt') return planCall(node, ofCalls, catalog)
  const writeOfCalls = writeThroughCalls(kind, node, functions, names)
  if (writeOfCalls) return { ...writeOfCalls, ...ofCalls }
  switch (kind) {
    case 'SelectStmt':
      return planSelect(node, text, names, ofCalls)
    case 'InsertStmt':
      return planWrite('insert', statement, text, names)
    case 'UpdateStmt':
      return planWrite('update', statement, text, names)
    case 'DeleteStmt':
      return planWrite('delete', statement, text, names)
    case 'MergeStmt':
    case 'CopyStmt':
    case 'TruncateStmt':
    case 'RefreshMatViewStmt':
      if (kind === 'CopyStmt' && !node.is_from) return { kind: 'none' }
      return { kind: 'unknownWrite', tables: ofRows(writtenTables(statement, names)), schemaChange: false }
    case 'VariableSetStmt': {
      const role = roleChangeOf(node)
      return { kind: 'session', settings: settingsChangeOf(node), ...(role && { role }) }
    }
    case 'DiscardStmt': {
      let settings = ANY_SETTINGS
      if (node.target === 'DISCARD_ALL') settings = { scope: 'reset' }
      return { kind: 'unknownWrite', tables: 'all', schemaChange: true, settings, role: UNKNOWN_ROLE }
    }
    case 'VariableShowStmt':
    case 'ListenStmt':
    case 'UnlistenStmt':
    case 'NotifyStmt':
    case 'DeallocateStmt':
    case 'DeclareCursorStmt':
    case 'FetchStmt':
    case 'ClosePortalStmt':
    case 'LockStmt':
    case 'PrepareStmt':
    case 'VacuumStmt':
    case 'CheckPointStmt':
    // What a deferred trigger writes counts with the write that queued it.
    case 'ConstraintsSetStmt':
      return { kind: 'none' }
    case 'ExplainStmt':
      return planExplain(node, names)
    case 'DoStmt':
      return { ...anyChange(kind), commits: MAY_COMMIT.test(JSON.stringify(node)) }
    case 'CreateStmt':
    case 'CreateTableAsStmt':
      return createdTemporary(kind, node, names) ?? anyChange(kind)
    case 'IndexStmt':
    case 'AlterTableStmt':
    case 'DropStmt':
      if (isOfTemporary(node, catalog)) return { kind: 'none' }
      return anyChange(kind)
    default:
      // Schema changes, `EXECUTE`, ...
      return anyChange(kind)
  }
}

/** A statement of `kind` that may have changed anything. */
function anyChange(kind: string): UnknownWritePlan {
  return { kind: 'unknownWrite', tables: 'all', schemaChange: true, ...sessionSetBy(kind) }
}

/** A `CALL`: it writes what its procedure does, or anything when that can't be told. */
function planCall(node: Node, ofCalls: SessionChange, catalog: Catalog): UnknownWritePlan {
  const procedure = namesOf(node.funccall.funcname).at(-1)
  // Created since the catalog was loaded.
  if (procedure === undefined || !catalog.functions.has(procedure)) return { ...anyChange('CallStmt'), commits: true }
  const tables = writesOfCalls(node, catalog)
  const commits = catalog.committingProcedures?.has(procedure) ?? false
  return { kind: 'unknownWrite', tables, schemaChange: tables === 'all', commits, ...ofCalls }
}

/** A statement writing through what it calls: a function of the app's that writes, a writing CTE, or `set_config()`,
 *  which may set settings; `undefined` for any other. */
function writeThroughCalls(kind: string, node: Node, functions: string[], names: Names): UnknownWritePlan | undefined {
  const { catalog } = names
  const writingCte = ((node.withClause?.ctes ?? []) as Node[]).some((c) => !c.CommonTableExpr.ctequery.SelectStmt)
  // A read writes what the functions of the app's it calls write (`writesOfCalls()`). Any other statement
  // calling a writing function may write any table.
  const read = kind === 'SelectStmt' && !node.intoClause && !writingCte
  const anyWriter = functions.some((name) => catalog.writingFunctions.has(name))
  let written: TableSet = new Set()
  if (read) written = writesOfCalls(node, catalog)
  else if (anyWriter) written = 'all'
  const writing = written === 'all' || written.size > 0
  const setConfigs = setConfigsOf(node)
  if (!writing && !writingCte && setConfigs.length === 0) return undefined
  if (!writing) written = writtenTables({ [kind]: node }, names)
  // A policy, a view, an index, … naming a function of the app's.
  const schemaChange = !QUERY_STATEMENTS.has(kind)
  const plan: UnknownWritePlan = { kind: 'unknownWrite', tables: 'all', schemaChange }
  if (DATA_STATEMENTS.has(kind)) plan.tables = ofRows(written)
  if (setConfigs.length > 0) plan.setConfigs = setConfigs
  return plan
}

/** A `SELECT`, which writes with `INTO`, or through a function a view or a policy it reads calls. */
function planSelect(node: Node, text: string | undefined, names: Names, ofCalls: SessionChange): Plan {
  if (node.intoClause) return createdTemporary('SelectStmt', node, names) ?? anyChange('SelectStmt')
  const read = planRead(node, text, names.catalog, names.searchPath)
  // A view or a policy it reads may call a function that writes: the read writes what that writes, as a call of
  // it in the statement does. Like a trigger's, such a function's role or settings don't count.
  const writes = writesReached(read.shape, names.catalog)
  if (writes) return { kind: 'unknownWrite', tables: ofRows(writes), schemaChange: false, ...ofCalls }
  return { ...read, ...ofCalls }
}

/** An `EXPLAIN`, which runs its statement with `ANALYZE` only. */
function planExplain(node: Node, names: Names): Plan {
  const analyze = ((node.options ?? []) as Node[]).findLast((o) => o.DefElem?.defname === 'analyze')
  if (!analyze || isOff(analyze.DefElem.arg)) return { kind: 'none' }
  return planOne(node.query, undefined, names)
}

/** Whether an option's value is false, as Postgres reads a Boolean option (`false`, `off`, `0`); none is true. */
function isOff(value: Node | undefined): boolean {
  if (value?.Integer) return !value.Integer.ival
  const text = value?.String?.sval?.toLowerCase()
  return text === 'false' || text === 'off'
}

function planTransaction(node: Node): Plan {
  const savepoint = node.savepoint_name as string
  switch (node.kind) {
    case 'TRANS_STMT_BEGIN':
    case 'TRANS_STMT_START': {
      const snapshotPer = snapshotPerIn(node.options)
      return { kind: 'transaction', action: 'begin', ...(snapshotPer && { snapshotPer }) }
    }
    case 'TRANS_STMT_COMMIT':
      return { kind: 'transaction', action: 'commit', chain: node.chain === true }
    case 'TRANS_STMT_ROLLBACK':
      return { kind: 'transaction', action: 'rollback', chain: node.chain === true }
    case 'TRANS_STMT_SAVEPOINT':
      return { kind: 'transaction', action: 'savepoint', savepoint }
    case 'TRANS_STMT_RELEASE':
      return { kind: 'transaction', action: 'release', savepoint }
    case 'TRANS_STMT_ROLLBACK_TO':
      return { kind: 'transaction', action: 'rollbackTo', savepoint }
    default:
      // Two-phase commit: the transaction may commit from another session, later.
      return { kind: 'unknownWrite', tables: 'all', schemaChange: false }
  }
}
