export { bodyOf, statementsOfBody, tablesReadBy, tablesReadByBody, tablesWrittenBy, setsSettings }
export type { FunctionBody }

import { parsePlPgSQLSync } from '#libpg-query'
import { readsOfCalls, writesOfCalls, union, type Catalog, type Table } from '../../../core/catalog.js'
import { namesOf, tablesIn, walk, type Node, type RangeVar } from '../../../core/tree.js'
import type { TableSet } from '../../../core/vocabulary.js'
import { parseStatements } from '../sql.js'

// `PLpgSQL_expr.parseMode`: a whole statement, an expression, an assignment (`target := value`).
const PARSE_STATEMENT = 0

const PARSE_EXPRESSION = 2

/** A function's or a trigger's statements, parsed, and whether they name every table it reads (`readsNamed`). */
type FunctionBody = { statements: Node[]; readsNamed: boolean }

/** Statements a trigger or a function may run that change no table but those their nodes name (`WRITES`): a SQL-standard
 *  body's `RETURN …` returns a value. */
const KNOWN_STATEMENTS = new Set([
  'SelectStmt',
  'InsertStmt',
  'UpdateStmt',
  'DeleteStmt',
  'MergeStmt',
  'NotifyStmt',
  'ReturnStmt',
  // What its procedure writes: `writesOfCalls()`.
  'CallStmt',
])

/** The PL/pgSQL statements whose reads are all in the SQL of their expressions (`PLpgSQL_expr`), which `statementsOf()`
 *  reads. A body running any other reads tables its SQL may not name (`FunctionBody.readsNamed`): `FETCH` and `MOVE` run the
 *  query of a cursor that may have been opened elsewhere and passed in, and `EXECUTE` and `FOR … IN EXECUTE` build
 *  theirs at run time. */
const READ_PLPGSQL_STATEMENTS = new Set(
  [
    'block',
    'assign',
    'if',
    'case',
    'loop',
    'while',
    'fori',
    'fors',
    'forc',
    'foreach_a',
    'exit',
    'return',
    'return_next',
    'return_query',
    'raise',
    'assert',
    'execsql',
    'getdiag',
    'open',
    'close',
    'perform',
    'call',
    'commit',
    'rollback',
  ].map((kind) => `PLpgSQL_stmt_${kind}`),
)

const WRITES = new Set(['InsertStmt', 'UpdateStmt', 'DeleteStmt', 'MergeStmt'])

/** Statements of a function's body that set its session's settings, or run code that may. */
const SETTING_STATEMENTS = new Set(['VariableSetStmt', 'DiscardStmt', 'DoStmt'])

/** Whether `statements` may set their session's settings: `SET`, `RESET`, `DISCARD`, `set_config()`, or code run as
 *  `DO`. */
function setsSettings(statements: Node[]): boolean {
  let sets = false
  walk(statements, (key, value) => {
    if (SETTING_STATEMENTS.has(key) || (key === 'FuncCall' && namesOf(value.funcname).at(-1) === 'set_config'))
      sets = true
  })
  return sets
}

/** The statements of a SQL function's `CREATE FUNCTION`: its SQL-standard body (`RETURN …`, `BEGIN ATOMIC …`), or
 *  those of its `AS` text. */
function bodyOf(definition: string): FunctionBody | null {
  const create = parseStatements(definition)?.[0]?.CreateFunctionStmt
  if (!create) return null
  const body = create.sql_body
  if (body) return { statements: statementsOfStandardBody(body), readsNamed: true }
  const as = ((create.options ?? []) as Node[]).find((option) => option.DefElem.defname === 'as')
  const source = as?.DefElem.arg.List.items[0]?.String?.sval
  if (typeof source !== 'string') return null
  const statements = parseStatements(source)
  return statements && { statements, readsNamed: true }
}

function statementsOfStandardBody(body: Node): Node[] {
  if (!body.List) return [body]
  // `BEGIN ATOMIC`'s statements are in a list in a list.
  return (body.List.items as Node[]).flatMap((list) => list.List.items ?? [])
}

/** The tables `statements` read: those they name, each name resolved by `named`, and those the app's functions they
 *  call read. */
function tablesReadBy(statements: Node[] | null, named: (table: RangeVar) => Table[], catalog: Catalog): TableSet {
  if (!statements) return 'all'
  const tables = new Set(tablesIn(statements).flatMap((table) => named(table).map((found) => found.id)))
  return union([tables, readsOfCalls(statements, catalog)])
}

/** `tablesReadBy()` a function's `body`. Every table when that can't be told: it doesn't parse, reads tables its SQL may
 *  not name, or names a table the catalog doesn't know (or a `WITH` query's name). */
function tablesReadByBody(body: FunctionBody | null, named: (table: RangeVar) => Table[], catalog: Catalog): TableSet {
  if (!body?.readsNamed || tablesIn(body.statements).some((table) => named(table).length === 0)) return 'all'
  return tablesReadBy(body.statements, named, catalog)
}

/**
 * The statements a function in `language` runs, a trigger's or one of the app's, by its `CREATE FUNCTION` (`definition`),
 * parsed. `null`, every table to `tablesReadByBody()` and `tablesWrittenBy()`, when they can't be told: it runs SQL built
 * at run time, isn't written in PL/pgSQL, or one of its statements doesn't parse.
 */
function statementsOfBody(language: string, definition: string): FunctionBody | null {
  if (language !== 'plpgsql') return null
  const shown = statementsOf(definition)
  if (!shown) return null
  const statements: Node[] = []
  for (const sql of shown.sql) {
    const parsed = parseStatements(sql)
    if (!parsed) return null
    statements.push(...parsed)
  }
  return { statements, readsNamed: shown.readsNamed }
}

/** The target of a PL/pgSQL assignment, `name :=` or `name =`. */
const ASSIGNED = /^[^:=]*:?=/

/** The SQL a PL/pgSQL function runs, every expression as a `SELECT`, from its `CREATE FUNCTION`, whose signature
 *  declares its parameters, its result columns and how it returns, and whether it names every table the function reads
 *  (`READ_PLPGSQL_STATEMENTS`). `null` when it runs SQL built at run time. */
function statementsOf(definition: string): { sql: string[]; readsNamed: boolean } | null {
  let parsed: unknown
  try {
    parsed = parsePlPgSQLSync(definition)
  } catch {
    return null
  }
  const statements: string[] = []
  let dynamic = false
  let readsNamed = true
  walk(parsed, (key, value) => {
    if (key === 'PLpgSQL_stmt_dynexecute' || key === 'PLpgSQL_stmt_dynfors' || key === 'dynquery') dynamic = true
    if (key.startsWith('PLpgSQL_stmt_') && !READ_PLPGSQL_STATEMENTS.has(key)) readsNamed = false
    if (key !== 'PLpgSQL_expr') return
    const { query, parseMode } = value as { query: string; parseMode: number }
    if (parseMode === PARSE_STATEMENT) statements.push(query)
    else if (parseMode === PARSE_EXPRESSION) statements.push(`SELECT ${query}`)
    else statements.push(`SELECT ${query.replace(ASSIGNED, '')}`)
  })
  if (dynamic) return null
  return { sql: statements, readsNamed }
}

/** Whether `tablesWrittenBy()` knows what a statement of this kind writes. */
function isKnownStatement(statement: Node): boolean {
  return Object.keys(statement).some((kind) => KNOWN_STATEMENTS.has(kind))
}

/**
 * The tables `statements` write, with what the writing functions they call write (`writesOfCalls()`). Every table when
 * that can't be told: they don't parse, one is other than a query, a write or `NOTIFY`, writes a table the catalog doesn't
 * know, or calls one of `Catalog.writingFunctions` whose writes `Catalog.functionWrites` doesn't hold.
 */
function tablesWrittenBy(statements: Node[] | null, named: (table: RangeVar) => Table[], catalog: Catalog): TableSet {
  if (!statements || !statements.every(isKnownStatement)) return 'all'
  const written: Table[][] = []
  walk(statements, (key, value) => {
    if (WRITES.has(key)) written.push(named(value.relation))
  })
  if (written.some((tables) => tables.length === 0)) return 'all'
  return union([new Set(written.flat().map((table) => table.id)), writesOfCalls(statements, catalog)])
}
