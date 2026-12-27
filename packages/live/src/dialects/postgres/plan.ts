export { planStatement }

import { union, writesOfCalls, type Catalog, type Table, type Write, type Written } from '../../core/catalog.js'
import { tablesChangedBy, alsoWrites, cascadesOf } from '../../core/effects.js'
import { names, quote, walk, type Node, type RangeVar } from '../../core/tree.js'
import { assert } from '../../util/assert.js'
import { HIDDEN_PREFIX, type TableSet } from '../../core/vocabulary.js'
import {
  namesHiddenColumns,
  ofRows,
  planRead,
  writesReached,
  ROLE_SETTINGS,
  UNKNOWN_ROLE,
  type Argument,
  type Plan,
  type RoleChange,
  type SearchPath,
  type SetConfig,
  type SettingsChange,
  type UnknownWritePlan,
  type WritePlan,
} from '../../engine/plan.js'
import { characterAt, parseStatements, spliceBytes, statementEnd } from './sql.js'

/** Statements that change rows only, and can run in a transaction of ours. */
const DATA_STATEMENTS = new Set(['SelectStmt', 'InsertStmt', 'UpdateStmt', 'DeleteStmt', 'MergeStmt'])

/** A change to the session's settings the text doesn't tell. */
const ANY_SETTINGS: SettingsChange = { scope: 'session', searchPath: 'unknown' }

/** The settings new sessions start with change: the database's sessions differ for good. */
const SESSION_STARTS: SettingsChange = { scope: 'start' }

/** What a statement whose changes can't be told may have changed. */
const ANYTHING: Plan = {
  kind: 'unknownWrite',
  tables: 'all',
  schemaChange: true,
  settings: ANY_SETTINGS,
  role: UNKNOWN_ROLE,
  unread: true,
}

/** Statements that may set a session's settings (they run any code). */
const SETS_SESSIONS = new Set(['DoStmt', 'CallStmt', 'ExecuteStmt'])
/** Statements that set the settings new sessions start with. */
const SETS_SESSION_STARTS = new Set(['AlterRoleSetStmt', 'AlterDatabaseSetStmt'])

/** What a statement's names name: tables of `catalog`, unqualified ones by `searchPath`, the `search_path` of the session
 *  sending it (`undefined` when unknown). */
type Names = { catalog: Catalog; searchPath: readonly string[] | undefined }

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
  const ofCalls = setsSession ? { role: UNKNOWN_ROLE, settings: ANY_SETTINGS } : {}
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
      if (kind === 'CopyStmt' && !node.is_from) return { kind: 'none' }
      return { kind: 'unknownWrite', tables: ofRows(writtenTables(statement, names)), schemaChange: false }
    case 'VariableSetStmt': {
      const role = roleChangeOf(node)
      return { kind: 'session', settings: settingsChangeOf(node), ...(role && { role }) }
    }
    case 'DiscardStmt': {
      const settings: SettingsChange = node.target === 'DISCARD_ALL' ? { scope: 'reset' } : ANY_SETTINGS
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
      return { kind: 'none' }
    case 'ExplainStmt':
      return planExplain(node, names)
    default:
      // Schema changes, `CALL`, `DO`, `EXECUTE`, `REFRESH MATERIALIZED VIEW`, ...: anything may have changed.
      return { kind: 'unknownWrite', tables: 'all', schemaChange: true, ...sessionSetBy(kind) }
  }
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
  const tables = writing ? written : writtenTables({ [kind]: node }, names)
  return {
    kind: 'unknownWrite',
    tables: DATA_STATEMENTS.has(kind) ? ofRows(tables) : 'all',
    schemaChange: false,
    ...(setConfigs.length > 0 ? { setConfigs } : {}),
  }
}

/** A `SELECT`, which writes with `INTO`, or through a function a view or a policy it reads calls. */
function planSelect(
  node: Node,
  text: string | undefined,
  names: Names,
  ofCalls: { role?: RoleChange; settings?: SettingsChange },
): Plan {
  if (node.intoClause) return { kind: 'unknownWrite', tables: 'all', schemaChange: true }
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
  return analyze && !isOff(analyze.DefElem.arg) ? planOne(node.query, undefined, names) : { kind: 'none' }
}

/** Whether an option's value is false, as Postgres reads a Boolean option (`false`, `off`, `0`); none is true. */
function isOff(value: Node | undefined): boolean {
  if (value?.Integer) return !value.Integer.ival
  const text = value?.String?.sval?.toLowerCase()
  return text === 'false' || text === 'off'
}

/** What a statement of `kind` the planner doesn't follow may set of its session: anything (`SETS_SESSIONS`), or what
 *  sessions start with (`SETS_SESSION_STARTS`). */
function sessionSetBy(kind: string): { settings?: SettingsChange; role?: RoleChange } {
  if (SETS_SESSIONS.has(kind)) return { settings: ANY_SETTINGS, role: UNKNOWN_ROLE }
  if (SETS_SESSION_STARTS.has(kind)) return { settings: SESSION_STARTS, role: UNKNOWN_ROLE }
  return {}
}

function planWrite(write: WritePlan['statement'], statement: Node, text: string | undefined, names: Names): Plan {
  const { catalog } = names
  const [node] = Object.values(statement) as [Node]
  const table = catalog.find(node.relation, names.searchPath)
  const upsert = node.onConflictClause?.action === 'ONCONFLICT_UPDATE'
  let assignments: Node[] | undefined
  if (write === 'update') assignments = node.targetList
  else if (upsert) assignments = node.onConflictClause.targetList
  const assigned = (assignments ?? []).map((t) => t.ResTarget.name as string)
  const also = table ? alsoWrites(table, upsert ? ['insert', 'update'] : [write], assigned, catalog) : 'all'
  const oldName = oldNameOf(node)
  const hasOld = catalog.serverVersion >= 180000 && !namesTable(node, oldName)
  // Without its old row, `xmax` tells whether an upsert inserted, which it can't return for a row it routes to a partition.
  const routesUpsert = upsert && !hasOld && table !== undefined && table.partitionKey.size > 0
  // Sent as written when the catalog can't name what else it changes: the locks naming that name its table too.
  if (!table || !text || also === 'all' || routesUpsert || namesHiddenColumns(text, [table]))
    return { kind: 'unknownWrite', tables: ofRows(writtenTables(statement, names)), schemaChange: false }
  const target = quote(node.relation.alias?.aliasname ?? node.relation.relname)
  const images = imagesOf(write, upsert, hasOld)
  // A delete's `RETURNING` names the rows it deleted by the table's own name.
  const old = write === 'delete' ? target : quote(oldName)
  const hidden = images.map(
    (image, i) => `${imageSql(image, { table, target, old, upsert })} AS "${HIDDEN_PREFIX}${i}"`,
  )
  const returning = node.returningClause?.exprs ?? node.returningList
  const hadReturning = Array.isArray(returning) && returning.length > 0
  const end = statementEnd(text)
  const appended = `${hadReturning ? ',' : ' RETURNING'} ${hidden.join(', ')}`
  const cascades = write === 'delete' ? cascadesRead(table, target, catalog) : undefined
  return {
    kind: 'write',
    table,
    statement: write,
    text: spliceBytes(text, end, appended),
    hadReturning,
    images,
    assigned,
    alsoWrites: also,
    // The cascades' columns go after the images: at the end of `appended`.
    ...(cascades && { cascades: { ...cascades, at: characterAt(text, end) + appended.length } }),
  }
}

/** The cascades of deleting rows of `table`, named `target`; `undefined` without any. Each row's are aggregated: a
 *  column of their images, or `NULL`. */
function cascadesRead(table: Table, target: string, catalog: Catalog): WritePlan['cascades'] {
  const cascades = cascadesOf(table, catalog, {
    rows: (column) => `= ${target}.${quote(column)}`,
    read: (child, alias, from) => {
      const columns = child.columns.map((c) => `${alias}.${quote(c.name)}::text`)
      return { text: `(SELECT json_agg(ARRAY[${columns.join(', ')}]) ${from})::text`, params: [] }
    },
  })
  return cascades?.of.length ? cascades : undefined
}

/** One of `imagesOf()` as SQL: `target` and `old` name the row the write returns and the one it had. */
function imageSql(
  image: WritePlan['images'][number],
  { table, target, old, upsert }: { table: Table; target: string; old: string; upsert: boolean },
): string {
  // A row an upsert inserted has no deleting transaction yet.
  if (image === 'inserted') return `(${target}.xmax::text = '0')::text`
  const source = image === 'old' ? old : target
  const values = table.columns.map((column) => `${source}.${quote(column.name)}::text`)
  // Typed: a table without columns gives an empty array.
  const row = `to_json(ARRAY[${values.join(', ')}]::text[])::text`
  // `NULL` for a row an upsert inserted: no row, which `IS NULL` can't tell from a row of `NULL`s.
  return image === 'old' && upsert ? `CASE WHEN ${old}.* IS DISTINCT FROM NULL THEN ${row} END` : row
}

/** The name of the old row in a write's `RETURNING`: `old`, unless `RETURNING WITH (OLD AS o)` names it `o`. */
function oldNameOf(node: Node): string {
  const options = (node.returningClause?.options ?? []) as Node[]
  const named = options.find((o) => o.ReturningOption.option === 'RETURNING_OPTION_OLD')
  return named?.ReturningOption.value ?? 'old'
}

/** Whether a write calls a table of its own `name`, which then means that table in its `RETURNING`. */
function namesTable({ relation, fromClause }: Node, name: string): boolean {
  let found = false
  walk({ relation, fromClause }, (key, value) => {
    if (key === 'SelectStmt') return false
    if ((value.alias?.aliasname ?? value.relname ?? value.aliasname) === name) found = true
    // An alias hides the names in what it names.
    return !value.alias
  })
  return found
}

/** The images of its rows a write returns: a delete's old row, the new row of others, and an update's old row too where
 *  the write can name it (`hasOld`), or else whether an upsert inserted. */
function imagesOf(write: WritePlan['statement'], upsert: boolean, hasOld: boolean): WritePlan['images'] {
  const images: WritePlan['images'] = write === 'delete' ? ['old'] : ['new']
  if (hasOld && (write === 'update' || upsert)) images.push('old')
  if (!hasOld && upsert) images.push('inserted')
  return images
}

function planTransaction(node: Node): Plan {
  const savepoint = node.savepoint_name as string
  switch (node.kind) {
    case 'TRANS_STMT_BEGIN':
    case 'TRANS_STMT_START':
      return { kind: 'transaction', action: 'begin' }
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

/** How `SET` or `RESET` changes its session's role: `SET [LOCAL] ROLE` names it. What `RESET ROLE`, `SET ROLE NONE`,
 *  `SESSION AUTHORIZATION` and `RESET ALL` go back to depends on how the session started and what it ran since. */
function roleChangeOf(node: Node): RoleChange | undefined {
  if (node.kind === 'VAR_RESET_ALL') return UNKNOWN_ROLE
  if (!ROLE_SETTINGS.has(node.name)) return undefined
  const named = node.name === 'role' && node.kind === 'VAR_SET_VALUE' ? node.args?.[0]?.A_Const?.sval?.sval : undefined
  if (typeof named !== 'string' || named === 'none') return UNKNOWN_ROLE
  return { kind: 'set', role: named, local: node.is_local === true }
}

/** How `SET` or `RESET` changes its session's settings. `SET TRANSACTION` lasts until its transaction ends. */
function settingsChangeOf(node: Node): SettingsChange {
  if (node.kind === 'VAR_RESET_ALL') return { scope: 'reset' }
  const scope = node.is_local || node.name === 'TRANSACTION' ? 'local' : 'session'
  return node.name === 'search_path' ? { scope, searchPath: searchPathOf(node) } : { scope }
}

/** The `search_path` `SET search_path` sets: `$user` names the session's user, which the text doesn't tell. */
function searchPathOf(node: Node): SearchPath {
  if (node.kind === 'VAR_SET_DEFAULT' || node.kind === 'VAR_RESET') return 'default'
  if (node.kind !== 'VAR_SET_VALUE') return 'unknown'
  const schemas = ((node.args ?? []) as Node[]).map((arg) => arg.A_Const?.sval?.sval as unknown)
  const named = schemas.every((schema): schema is string => typeof schema === 'string' && schema !== '$user')
  return named ? schemas : 'unknown'
}

/** `node`'s `set_config()` calls, as far as the text tells. */
function setConfigsOf(node: Node): SetConfig[] {
  const calls: SetConfig[] = []
  walk(node, (key, value) => {
    if (key !== 'FuncCall' || names(value.funcname).at(-1) !== 'set_config') return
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

/** The tables a statement may write: those its `INSERT`, `UPDATE`, `DELETE`, `MERGE`, `COPY` and `TRUNCATE` write, with
 *  what their writes reach, and what reading the tables it names writes (`Table.writes`). */
function writtenTables(statement: Node, { catalog, searchPath }: Names): TableSet {
  const written: Written[] = []
  const read: Table[] = []
  const queries = new Set<string>()
  const named: { name: RangeVar; writes?: (Write | undefined)[] }[] = []
  let cascade = false
  walk(statement, (key, value) => {
    if (key === 'CommonTableExpr') queries.add(value.ctename)
    else if (key === 'RangeVar' && value.relname) named.push({ name: value as RangeVar })
    else if (key === 'TruncateStmt') {
      cascade = value.behavior === 'DROP_CASCADE'
      for (const name of value.relations as Node[]) named.push({ name: name.RangeVar, writes: ['truncate'] })
    } else if (value.relation) {
      const writesOf = TARGET_WRITES[key]
      if (writesOf) named.push({ name: value.relation, writes: writesOf(value) })
    }
  })
  for (const { name, writes } of named) {
    const tables = catalog.named(name, searchPath)
    // A name the catalog doesn't know may be a `WITH` query's, which writes nothing.
    if (tables.length === 0 && !writes && !name.schemaname && queries.has(name.relname)) continue
    if (tables.length === 0) return 'all'
    read.push(...tables)
    for (const table of tables) for (const write of writes ?? []) written.push([table.id, write])
  }
  // `TRUNCATE … CASCADE` empties the tables referencing those it empties, whatever their foreign keys' actions.
  // A table this adds to `written` is reached by the loop too.
  if (cascade)
    for (const [emptied] of written) {
      const table = catalog.tables.get(emptied)
      if (!table) return 'all'
      for (const { table: id } of table.referencedBy)
        if (!written.some(([other]) => other === id)) written.push([id, 'truncate'])
    }
  const reached = reachedBy(read, catalog)
  return union([tablesChangedBy(written, catalog), ...reached.flatMap((table) => table.writes ?? [])])
}

/** The tables reading `read` reaches: a read of a view or of a table with row level security policies calls the
 *  functions they call. */
function reachedBy(read: Table[], catalog: Catalog): Table[] {
  const reached: Table[] = []
  for (const table of read) {
    if (table.alsoReads === 'all') return [...catalog.tables.values()]
    reached.push(table)
    for (const id of table.alsoReads) {
      const also = catalog.tables.get(id)
      if (also) reached.push(also)
    }
  }
  return reached
}

/** The write each `WHEN` clause of a `MERGE` makes; `DO NOTHING` makes none, and another any kind. */
const MERGE_WRITES: Record<string, Write[]> = {
  CMD_INSERT: ['insert'],
  CMD_UPDATE: ['update'],
  CMD_DELETE: ['delete'],
  CMD_NOTHING: [],
}

/** The writes of each statement writing the rows of its `relation`: any kind (`undefined`) when unknown. */
const TARGET_WRITES: Record<string, (node: Node) => (Write | undefined)[]> = {
  InsertStmt: (node) => (node.onConflictClause?.action === 'ONCONFLICT_UPDATE' ? ['insert', 'update'] : ['insert']),
  UpdateStmt: () => ['update'],
  DeleteStmt: () => ['delete'],
  MergeStmt: (node) =>
    ((node.mergeWhenClauses ?? []) as Node[]).flatMap(
      ({ MergeWhenClause: clause }) => MERGE_WRITES[clause.commandType] ?? [undefined],
    ),
  CopyStmt: () => ['insert'],
}
