export { planSqlite, planPragma }

import type { Catalog, Table, Written } from '../../core/catalog.js'
import { alsoWrites, cascadesOf, tablesChangedBy } from '../../core/effects.js'
import { topLevel, type Token } from '../../core/dialect.js'
import { quote, sqlString } from '../../core/tree.js'
import { foldAscii } from '../../core/collation.js'
import { HIDDEN_PREFIX, type TableSet } from '../../core/vocabulary.js'
import { assert } from '../../util/assert.js'
import {
  namesHiddenColumns,
  planRead,
  type ChangedTables,
  type Plan,
  type PositionalWrite,
  type WritePlan,
} from '../../engine/plan.js'
import { SQLITE, numberParams, tokensOf } from './dialect.js'
import { CannotLower, identifier, lastName, Lowering, objectName, variant, writeTarget } from './lower.js'
import { parseSqlite, type Ast } from './parser.js'

/** Pragmas that only read the schema. */
const READING_PRAGMAS = new Set(['table_info', 'table_xinfo', 'table_list', 'index_list', 'index_info', 'index_xinfo'])
  .add('foreign_key_list')
  .add('database_list')
/** Pragmas that set how a connection runs, changing no row and no statement's meaning; `foreign_keys` too, turned on:
 *  every row a key's action changes is in the change log, and without one the catalog knows every key's actions. */
const SETTING_PRAGMAS = new Set(['busy_timeout', 'cache_size', 'journal_mode', 'synchronous', 'mmap_size'])
const ON = new Set(['on', 'true', 'yes', '1'])

/** What a statement the parser can't read may have changed: anything, a table or the schema. */
const ANYTHING: Plan = { kind: 'unknownWrite', tables: 'all', schemaChange: true, unread: true }

/** What a SQLite statement may change, and how to bound a read by its result. */
function planSqlite(text: string, catalog: Catalog): Plan {
  const pragma = planPragma(text)
  if (pragma) return pragma
  const numbered = numberParams(text)
  const parsed = parseSqlite(numbered)
  // A statement the parser can't read may still run: any but a read may have changed anything.
  if (!parsed) return isRead(tokensOf(text)) ? readOfNamed(text, catalog) : ANYTHING
  const { statements } = parsed
  const lowering = new Lowering(numbered, parsed)
  if (statements.length !== 1)
    return { kind: 'several', plans: statements.map((s) => planOne(s, undefined, lowering, catalog)) }
  const [statement] = statements
  assert(statement)
  return planOne(statement, numbered, lowering, catalog)
}

/** A pragma's argument: none, `= value` or `(value)`. */
const PRAGMA_ARGUMENT = /^(?:=([^;]+)|\(([^;]+)\))?$/

/** A single `PRAGMA` statement, read from its tokens: the parser takes some of SQLite's spellings only (not
 *  `foreign_keys = ON`, nor `table_info(t)`). `undefined` for other text. */
function planPragma(text: string): Plan | undefined {
  const tokens = tokensOf(text).map((t) => t.word ?? t.text)
  if (tokens[0] !== 'pragma') return undefined
  if (tokens.at(-1) === ';') tokens.pop()
  const [rawName, ...rest] = tokens[2] === '.' ? tokens.slice(3) : tokens.slice(1)
  const name = rawName && nameOf(rawName)
  const argument = PRAGMA_ARGUMENT.exec(rest.join(''))
  if (!name || !argument) return undefined
  const [, assigned, called] = argument
  if (assigned === undefined && READING_PRAGMAS.has(name)) return { kind: 'none' }
  if (SETTING_PRAGMAS.has(name)) return { kind: 'none' }
  const value = assigned ?? called
  if (name === 'temp_store') return value === undefined ? { kind: 'none' } : { kind: 'tempDropped' }
  if (name === 'foreign_keys' && (value === undefined || ON.has(value))) return { kind: 'none' }
  return { kind: 'unknownWrite', tables: 'all', schemaChange: true }
}

/** A quoted name (`"name"`, `'name'`, `` `name` ``, `[name]`) as SQLite reads it, in lower case: it ignores a name's
 *  case. Other text as it is. */
function nameOf(text: string): string {
  const close = { '"': '"', "'": "'", '`': '`', '[': ']' }[text.charAt(0)]
  if (!close || text.length < 2 || !text.endsWith(close)) return text
  const name = text.slice(1, -1)
  return (close === ']' ? name : name.replaceAll(close + close, close)).toLowerCase()
}

/** `text`: the statement's whole text, its parameters numbered, when it can be sent rewritten. */
function planOne(statement: Ast, text: string | undefined, lowering: Lowering, catalog: Catalog): Plan {
  const [kind, node] = variant(statement)
  switch (kind) {
    case 'Query': {
      // `WITH … INSERT`, `UPDATE` or `DELETE`: a write, sent as written, since reading its rows first would need its CTEs.
      const [body, write] = variant(node.body)
      if (body === 'Insert' || body === 'Update' || body === 'Delete') return planWrite(write, undefined, catalog)
      return planSelect(node, text, lowering, catalog)
    }
    case 'Insert':
    case 'Update':
    case 'Delete':
      return planWrite(statement, text, catalog)
    case 'StartTransaction':
      return { kind: 'transaction', action: 'begin' }
    case 'Commit':
      return { kind: 'transaction', action: 'commit', chain: false }
    case 'Rollback':
      if (!node.savepoint) return { kind: 'transaction', action: 'rollback', chain: false }
      return { kind: 'transaction', action: 'rollbackTo', savepoint: identifier(node.savepoint) }
    case 'Savepoint':
      return { kind: 'transaction', action: 'savepoint', savepoint: identifier(node.name) }
    case 'ReleaseSavepoint':
      return { kind: 'transaction', action: 'release', savepoint: identifier(node.name) }
    case 'Explain':
    case 'ExplainTable':
      return { kind: 'none' }
    case 'Pragma':
      if (!node.is_eq && READING_PRAGMAS.has(objectName(node.name).join('.'))) return { kind: 'none' }
      return { kind: 'unknownWrite', tables: 'all', schemaChange: true }
    default:
      // Schema changes, `ATTACH`, `VACUUM`, …: anything may have changed.
      return { kind: 'unknownWrite', tables: 'all', schemaChange: true }
  }
}

function planSelect(query: Ast, text: string | undefined, lowering: Lowering, catalog: Catalog): Plan {
  let select
  try {
    select = lowering.query(query)
  } catch (error) {
    if (!(error instanceof CannotLower)) throw error
    return readOfNamed(lowering.text, catalog)
  }
  const plan = planRead(select, text, catalog, catalog.defaultSearchPath)
  if (!plan.liveText) return plan
  const { text: liveText, params } = SQLITE.bindParams(plan.liveText)
  return { ...plan, liveText, liveValues: params }
}

/** Whether a statement only reads: one `SELECT` or `VALUES`, under a `WITH` or not. */
function isRead(tokens: Token[]): boolean {
  const words = new Set(tokens.map((token) => token.word))
  const reads = ['select', 'values', 'with'].includes(tokens[0]?.word ?? '')
  return reads && !WRITING_WORDS.some((word) => words.has(word)) && tokens.slice(0, -1).every((t) => t.text !== ';')
}

const WRITING_WORDS = ['insert', 'update', 'delete', 'replace']

/** A read the planner can't follow: any change to a table its text names counts, or to any table when it reads one the
 *  catalog doesn't know. */
function readOfNamed(text: string, catalog: Catalog): Plan {
  const tokens = tokensOf(text)
  const nameAt = (i: number) => foldAscii(nameOf(tokens[i]?.text ?? ''))
  const isQuery = (i: number) => tokens[i + 1]?.word === 'as' && tokens[i + 2]?.text === '('
  const queries = new Set(tokens.map((_, i) => (isQuery(i) ? nameAt(i) : undefined)))
  const read = tokens.flatMap((token, i) => {
    const relname = nameAt(i)
    const isSource = ['from', 'join'].includes(tokens[i - 1]?.word ?? '') && token.text !== '('
    return isSource || catalog.tables.has(`main.${relname}`) ? [relname] : []
  })
  // A table whose columns are named anew counts whole.
  const fromClause = read
    .filter((relname) => !queries.has(relname))
    .map((relname) => ({ RangeVar: { relname, alias: { aliasname: relname, colnames: [] } } }))
  return { ...planRead({ fromClause }, undefined, catalog, catalog.defaultSearchPath), shareable: false }
}

/** A write: its rows and those of its triggers and foreign keys are in the connection's change log, or, without one
 *  (D1), its `RETURNING` gives its rows. What `REPLACE` deletes is in neither: its tables count as changed whole. */
function planWrite(statement: Ast, text: string | undefined, catalog: Catalog): Plan {
  const target = writeTarget(statement)
  const table = target && catalog.find(target, catalog.defaultSearchPath)
  const [, write] = variant(statement)
  const whole: ChangedTables = table ? tablesChangedBy([[table.id, undefined]], catalog) : 'all'
  // A write to a table the catalog can't name may write any.
  const replaces = write.or === 'Replace' || (table ? table.conflictReplace === true : true)
  if (catalog.changeLog)
    return { kind: 'logged', tables: whole, also: replaces || table?.virtual ? whole : replacedBy(whole, catalog) }
  const widens = !replaces && table && text && !table.virtual && !table.isView && !namesHiddenColumns(text, [table])
  const widened = widens ? widenedWrite(statement, text, table, catalog) : undefined
  const plan = widened ?? { kind: 'unknownWrite' as const, tables: whole, schemaChange: false }
  return failureKeeps(write, whole, catalog) ? plan : { ...plan, undoneByFailure: true }
}

/** The tables the triggers of `tables` may write with `REPLACE` (`Table.alsoReplaces`), and those writing them changes. */
function replacedBy(tables: TableSet, catalog: Catalog): TableSet {
  const replaced: Written[] = []
  for (const table of tables === 'all' ? catalog.tables.values() : [...tables].map((id) => catalog.tables.get(id))) {
    const also = table?.alsoReplaces ?? new Set()
    if (also === 'all') return 'all'
    for (const id of also) replaced.push([id, undefined])
  }
  return tablesChangedBy(replaced, catalog)
}

/** Whether `write`, failing, may keep the rows it changed before: under an `OR FAIL` of its own, a `FAIL` conflict
 *  clause or a `RAISE(FAIL)` of a table it may write, or in a table whose writes aren't undone with it (a virtual
 *  table's). Any other failure undoes the statement. */
function failureKeeps(write: Ast, tables: TableSet, catalog: Catalog): boolean {
  if (write.or === 'Fail' || tables === 'all') return true
  return [...tables].some((id) => {
    const table = catalog.tables.get(id)
    return !table || table.virtual === true || table.failKeepsChanges === true
  })
}

/** `statement` with an image of each row it writes appended to its `RETURNING` list: the new row, or the deleted one.
 *  An `UPDATE`'s old rows, and the rows an upsert conflicts with, are read first when its rows can be named the same
 *  way (`readsFirst`); otherwise an `UPDATE`'s assigned columns had unknown values, as on Postgres 17, and an upsert,
 *  whose `RETURNING` doesn't tell an inserted row from an updated one, counts its table whole. */
function widenedWrite(statement: Ast, text: string, table: Table, catalog: Catalog): WritePlan | undefined {
  const [kind, write] = variant(statement)
  const written = kind === 'Insert' ? 'insert' : kind === 'Update' ? 'update' : 'delete'
  const update = write.on?.OnConflict?.action?.DoUpdate
  if (write.on && !update && write.on.OnConflict?.action !== 'DoNothing') return undefined
  const assigned = assignedBy(update ?? write)
  if (!assigned) return undefined
  const also = alsoWrites(table, update ? ['insert', 'update'] : [written], assigned, catalog)
  if (also === 'all') return undefined
  // `UPDATE t AS a … RETURNING a.x` fails: the image names its columns bare.
  const image = `json_array(${table.columns.map((c) => SQLITE.text(quote(c.name), c)).join(', ')}) AS "${HIDDEN_PREFIX}0"`
  let where: string | undefined
  if (written !== 'insert') where = writtenRows(statement, text, table, catalog)
  else if (update) where = conflictingRows(write, table)
  if (update && where === undefined) return undefined
  // A delete's cascades, read first: SQLite runs its `RETURNING` subqueries after them.
  const cascades = written === 'delete' && where !== undefined ? cascadesFrom(where, table, catalog) : undefined
  const hadReturning = write.returning?.length > 0
  const appended = `${hadReturning ? ',' : ' RETURNING'} ${image}`
  const sent = SQLITE.bindParams(SQLITE.insertAt(text, SQLITE.statementEnd(text), appended))
  let cut: PositionalWrite | undefined
  return {
    kind: 'write',
    table,
    statement: written,
    text: sent.text,
    params: sent.params,
    hadReturning,
    images: [written === 'delete' ? 'old' : 'new'],
    assigned,
    alsoWrites: also,
    alsoWritesPerRow: true,
    positional: () => (cut ??= positionally(write, text, table, image)),
    ...(where !== undefined &&
      written !== 'delete' && { readsFirst: SQLITE.bindParams(`SELECT ${image} FROM ${where}`) }),
    ...(update && { conflictTarget: conflictTargetOf(write) }),
    ...(cascades && cascades.of.length > 0 && { cascades }),
  }
}

/** The columns an `UPDATE`'s `SET`, or an upsert's, assigns; `undefined` when one isn't named. */
function assignedBy(write: Ast): string[] | undefined {
  const assigned: string[] = []
  for (const { target } of write.assignments ?? ([] as Ast[])) {
    const columns = target.ColumnName ? [target.ColumnName] : (target.Tuple as Ast[][] | undefined)
    if (!columns) return undefined
    for (const name of columns) assigned.push(lastName(name))
  }
  return assigned
}

/** The cascades of deleting the rows `where` names, each read by a query of ours first. */
function cascadesFrom(where: string, table: Table, catalog: Catalog): ReturnType<typeof cascadesOf> {
  return cascadesOf(table, catalog, {
    rows: (column) => `IN (SELECT ${quote(column)} FROM ${where})`,
    read: (child, alias, from) => {
      const columns = child.columns.map((c) => SQLITE.text(`${alias}.${quote(c.name)}`, c))
      return SQLITE.bindParams(`json_array(${columns.join(', ')}) AS "${HIDDEN_PREFIX}i" ${from}`)
    },
  })
}

/** `write` with each column of its own `RETURNING` aliased by its position (a `*` spelled out, an alias dropped), then
 *  `image`, and a read of no rows giving the names SQLite gives those columns; `undefined` when the list can't be cut
 *  into its items. */
function positionally(write: Ast, text: string, table: Table, image: string): PositionalWrite | undefined {
  const items = (write.returning ?? []) as Ast[]
  const end = SQLITE.statementEnd(text)
  const pieces: string[] = []
  let clause: number | undefined
  let from: number | undefined
  for (const [, token] of topLevel(tokensOf(text.slice(0, end)))) {
    if (token.word === 'returning') {
      clause = token.start
      from = token.end
      pieces.length = 0
    } else if (from !== undefined && token.text === ',') {
      pieces.push(text.slice(from, token.start).trim())
      from = token.end
    }
  }
  if (from !== undefined) pieces.push(text.slice(from, end).trim())
  if (pieces.length !== items.length) return undefined
  const columns: string[] = []
  for (const [i, item] of items.entries()) {
    const piece = pieces[i]
    assert(piece !== undefined)
    if (item.Wildcard || item.QualifiedWildcard) columns.push(...table.columns.map((c) => quote(c.name)))
    else if (item.ExprWithAlias) columns.push(withoutAlias(piece))
    else columns.push(piece)
  }
  const keys = columns.map((_, i) => `${HIDDEN_PREFIX}r${i}`)
  const list = [...columns.map((column, i) => `${column} AS "${keys[i]}"`), image].join(', ')
  const before = clause === undefined ? `${text.slice(0, end)} ` : text.slice(0, clause)
  const names =
    pieces.length > 0 ? SQLITE.bindParams(`SELECT ${pieces.join(', ')} FROM ${table.sqlName} LIMIT 0`) : undefined
  return { ...SQLITE.bindParams(`${before}RETURNING ${list}${text.slice(end)}`), keys, ...(names && { names }) }
}

/** An aliased item's expression: its text without its alias, nor the `AS` before it. */
function withoutAlias(item: string): string {
  const tokens = tokensOf(item)
  const last = tokens.length - 1
  const alias = tokens[tokens[last - 1]?.word === 'as' ? last - 1 : last]
  assert(alias)
  return item.slice(0, alias.start).trim()
}

/** The rows an `UPDATE` or a `DELETE` of `table` writes, named in its own words (`AS a WHERE …`), unless it has more
 *  than a `WHERE` (an update's `FROM`, `ORDER BY`, `LIMIT`) or its `WHERE` calls a volatile function, which a second
 *  read could answer otherwise. */
function writtenRows(statement: Ast, text: string, table: Table, catalog: Catalog): string | undefined {
  const [kind, write] = variant(statement)
  if ((kind === 'Update' && write.from) || write.limit || write.order_by?.length) return undefined
  const tokens = tokensOf(text)
  let where: number | undefined
  let end = tokens.length
  for (const [i, token] of topLevel(tokens)) {
    if (token.word === 'where') where = i
    else if (where !== undefined && (token.text === ';' || token.word === 'returning')) {
      end = i
      break
    }
  }
  const condition = where === undefined ? [] : tokens.slice(where, end)
  if (condition.some((t, i) => t.word && catalog.volatileFunctions.has(t.word) && condition[i + 1]?.text === '('))
    return undefined
  const { alias } = (kind === 'Update' ? write.table : (write.from.WithFromKeyword ?? write.from.WithoutKeyword)[0])
    .relation.Table
  const named = table.sqlName + (alias ? ` AS ${quote(identifier(alias.name))}` : '')
  const [first] = condition
  const last = condition.at(-1)
  if (!first || !last) return named
  return `${named} ${text.slice(first.start, last.end)}`
}

/** The columns of an upsert's conflict target, `undefined` when it names none. */
function conflictTargetOf(write: Ast): string[] | undefined {
  return (write.on.OnConflict.conflict_target?.Columns as Ast[] | undefined)?.map(identifier)
}

/** The rows an upsert of `VALUES` conflicts with, by the columns of its conflict target: each value a parameter or a
 *  literal. */
function conflictingRows(write: Ast, table: Table): string | undefined {
  const target = conflictTargetOf(write)
  const rows = write.source?.body?.Values?.rows as Ast[] | undefined
  if (!target || !rows || write.source.order_by || write.source.limit_clause) return undefined
  const listed = (write.columns as Ast[][]).map(lastName)
  const columns = listed.length > 0 ? listed : table.columns.filter((c) => !c.generated).map((c) => c.name)
  const at = target.map((column) => columns.indexOf(column))
  if (at.includes(-1)) return undefined
  const values = rows.map((row) =>
    at.map((i) => {
      const expression = (row.content as Ast[])[i]
      assert(expression)
      return literalOf(expression)
    }),
  )
  if (values.flat().includes(undefined)) return undefined
  const keys = target.map(quote).join(', ')
  const tuples = values.map((row) => `(${row.join(', ')})`).join(', ')
  return `${table.sqlName} WHERE (${keys}) IN (VALUES ${tuples})`
}

/** A parameter or a literal value, as written. */
function literalOf(expression: Ast): string | undefined {
  const value = expression.Value?.value
  if (typeof value?.Placeholder === 'string') return value.Placeholder
  if (value?.Number) return String(value.Number[0])
  if (typeof value?.SingleQuotedString === 'string') return sqlString(value.SingleQuotedString)
  if (value === 'Null') return 'NULL'
  return undefined
}
