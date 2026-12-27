export { setConfigsChange, ROLE_SETTINGS, UNKNOWN_ROLE }
export type { Argument, RoleChange, SearchPath, SetConfig, SettingsChange }

import type { SnapshotPer } from '../core/catalog.js'

/**
 * How a statement changes its session's role (`Plan.role`):
 * - `set`: to the role `SET [LOCAL] ROLE` names.
 * - `unknown`: to a role it doesn't name: a function of the app's, `DO`, `CALL`, `set_config()` of the role,
 *   `RESET ROLE`, `SET ROLE NONE`, `SESSION AUTHORIZATION`, `RESET ALL`, `DISCARD`.
 */
type RoleChange = { kind: 'set'; role: string; local: boolean } | { kind: 'unknown' }

/** A `search_path` as a session's statements set it: as sessions start (`default`), the schemas it names, or one the
 *  text doesn't tell (`unknown`). */
type SearchPath = 'default' | 'unknown' | readonly string[]

/** How a statement changes its session's settings: until its transaction ends (`local`), for good (`session`), back to
 *  how sessions start (`reset`: `RESET ALL`, `DISCARD ALL`), or how sessions start from now on (`start`: `ALTER ROLE …
 *  SET`), which makes the database's sessions differ for good. `searchPath`: the `search_path` it sets, if it does;
 *  `snapshotPer`: that of its transaction (`local`), or of the session's next ones. */
type SettingsChange = {
  scope: 'local' | 'session' | 'reset' | 'start'
  searchPath?: SearchPath
  snapshotPer?: SnapshotPer | 'default'
}

/** An argument of a call: written out, a parameter (its index in the values), or an expression the text doesn't tell
 *  the value of. */
type Argument =
  | { kind: 'constant'; value: string | boolean | null }
  | { kind: 'param'; index: number }
  | { kind: 'expression' }

/** A `set_config(name, value, local)` call. */
type SetConfig = { name: Argument; local: Argument }

const UNKNOWN_ROLE: RoleChange = { kind: 'unknown' }

/** The settings naming a session's role. */
const ROLE_SETTINGS = new Set(['role', 'session_authorization'])

/** How a statement's `set_config()` calls, given `values`, change its session: its role to one they don't name when
 *  one may set it, and its settings, the `search_path` among them when one may set it. */
function setConfigsChange(
  setConfigs: SetConfig[],
  values: readonly unknown[],
): { role?: RoleChange; settings: SettingsChange } {
  const names = setConfigs.map((call) => valueOf(call.name, values))
  const setsRole = names.some((name) => typeof name !== 'string' || ROLE_SETTINGS.has(name.toLowerCase()))
  const setsPath = names.some((name) => typeof name !== 'string' || name.toLowerCase() === 'search_path')
  // `set_config(…, true)` lasts until the transaction ends; any other, for good.
  let scope: SettingsChange['scope'] = 'session'
  if (setConfigs.every((call) => valueOf(call.local, values) === true)) scope = 'local'
  const settings: SettingsChange = { scope, ...(setsPath && { searchPath: 'unknown' }) }
  return { ...(setsRole && { role: UNKNOWN_ROLE }), settings }
}

/** What `argument` is bound to; `undefined` when the text doesn't tell. */
function valueOf(argument: Argument, values: readonly unknown[]): unknown {
  switch (argument.kind) {
    case 'constant':
      return argument.value
    case 'param':
      return values[argument.index]
    case 'expression':
      return undefined
  }
}
