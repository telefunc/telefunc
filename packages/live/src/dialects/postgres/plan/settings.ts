export { ANY_SETTINGS, roleChangeOf, sessionSetBy, setConfigsOf, settingsChangeOf, snapshotPerAt, snapshotPerIn }

import type { SnapshotPer } from '../../../core/catalog.js'
import { namesOf, walk, type Node } from '../../../core/tree.js'
import {
  ROLE_SETTINGS,
  UNKNOWN_ROLE,
  type Argument,
  type RoleChange,
  type SearchPath,
  type SetConfig,
  type SettingsChange,
} from '../../../engine/sessionSettings.js'

/** A change to the session's settings the text doesn't tell. */
const ANY_SETTINGS: SettingsChange = { scope: 'session', searchPath: 'unknown' }

/** The settings new sessions start with change: the database's sessions differ for good. */
const SESSION_STARTS: SettingsChange = { scope: 'start' }

/** Statements that may set a session's settings (they run any code). */
const SETS_SESSIONS = new Set(['DoStmt', 'CallStmt', 'ExecuteStmt'])

/** Statements that set the settings new sessions start with. */
const SETS_SESSION_STARTS = new Set(['AlterRoleSetStmt', 'AlterDatabaseSetStmt'])

/** What a statement of `kind` the planner doesn't follow may set of its session: anything (`SETS_SESSIONS`), or what
 *  sessions start with (`SETS_SESSION_STARTS`). */
function sessionSetBy(kind: string): { settings?: SettingsChange; role?: RoleChange } {
  if (SETS_SESSIONS.has(kind)) return { settings: ANY_SETTINGS, role: UNKNOWN_ROLE }
  if (SETS_SESSION_STARTS.has(kind)) return { settings: SESSION_STARTS, role: UNKNOWN_ROLE }
  return {}
}

/** How `SET` or `RESET` changes its session's role: `SET [LOCAL] ROLE` names it. What `RESET ROLE`, `SET ROLE NONE`,
 *  `SESSION AUTHORIZATION` and `RESET ALL` go back to depends on how the session started and what it ran since. */
function roleChangeOf(node: Node): RoleChange | undefined {
  if (node.kind === 'VAR_RESET_ALL') return UNKNOWN_ROLE
  if (!ROLE_SETTINGS.has(node.name)) return undefined
  if (node.name !== 'role' || node.kind !== 'VAR_SET_VALUE') return UNKNOWN_ROLE
  const named: unknown = node.args?.[0]?.A_Const?.sval?.sval
  if (typeof named !== 'string' || named === 'none') return UNKNOWN_ROLE
  return { kind: 'set', role: named, local: node.is_local === true }
}

/** How `SET` or `RESET` changes its session's settings. `SET TRANSACTION` lasts until its transaction ends. */
function settingsChangeOf(node: Node): SettingsChange {
  if (node.kind === 'VAR_RESET_ALL') return { scope: 'reset' }
  let scope: SettingsChange['scope'] = 'session'
  if (node.is_local || node.name === 'TRANSACTION') scope = 'local'
  if (node.name === 'search_path') return { scope, searchPath: searchPathOf(node) }
  const snapshotPer = snapshotPerOf(node)
  return { scope, ...(snapshotPer && { snapshotPer }) }
}

/** What `SET TRANSACTION`, `SET SESSION CHARACTERISTICS` or `SET default_transaction_isolation` makes snapshots be taken
 *  for. A default set `LOCAL` holds for no transaction. */
function snapshotPerOf(node: Node): SnapshotPer | 'default' | undefined {
  if (node.kind === 'VAR_SET_MULTI') return snapshotPerIn(node.args)
  if (node.name !== 'default_transaction_isolation' || node.is_local) return undefined
  const level: unknown = node.args?.[0]?.A_Const?.sval?.sval
  if (typeof level !== 'string') return 'default'
  return snapshotPerAt(level)
}

/** What a transaction whose modes are `options` takes its snapshots for, when they name its isolation level. */
function snapshotPerIn(options: Node[] = []): SnapshotPer | undefined {
  const isolation = options.findLast((option) => option.DefElem?.defname === 'transaction_isolation')
  const level: unknown = isolation?.DefElem.arg.A_Const.sval.sval
  if (typeof level !== 'string') return undefined
  return snapshotPerAt(level)
}

/** What a transaction takes its snapshots for at isolation `level`. */
function snapshotPerAt(level: string): SnapshotPer {
  if (['read committed', 'read uncommitted'].includes(level.toLowerCase())) return 'statement'
  return 'transaction'
}

/** The `search_path` `SET search_path` sets: `$user` names the session's user, which the text doesn't tell. */
function searchPathOf(node: Node): SearchPath {
  if (node.kind === 'VAR_SET_DEFAULT' || node.kind === 'VAR_RESET') return 'default'
  if (node.kind !== 'VAR_SET_VALUE') return 'unknown'
  const schemas = ((node.args ?? []) as Node[]).map((arg) => arg.A_Const?.sval?.sval as unknown)
  if (!schemas.every(isSchemaName)) return 'unknown'
  return schemas
}

function isSchemaName(schema: unknown): schema is string {
  return typeof schema === 'string' && schema !== '$user'
}

/** `node`'s `set_config()` calls, as far as the text tells. */
function setConfigsOf(node: Node): SetConfig[] {
  const calls: SetConfig[] = []
  walk(node, (key, value) => {
    if (key !== 'FuncCall' || namesOf(value.funcname).at(-1) !== 'set_config') return
    calls.push({ name: argumentOf(value.args?.[0]), local: argumentOf(value.args?.[2]) })
  })
  return calls
}

function argumentOf(node: Node | undefined): Argument {
  const argument = node?.TypeCast?.arg ?? node
  if (argument?.ParamRef) return { kind: 'param', index: argument.ParamRef.number - 1 }
  const constant = argument?.A_Const
  if (!constant) return { kind: 'expression' }
  if (constant.isnull) return { kind: 'constant', value: null }
  if (constant.boolval) return { kind: 'constant', value: constant.boolval.boolval === true }
  return { kind: 'constant', value: constant.sval?.sval ?? null }
}
