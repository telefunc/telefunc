export { analyzeRead }
export type { ReadShape, Alias, TopAlias, ChildAlias, ExistsAlias, AntiAlias, Join, Correlation, Route, SortKey, Bound }
export type { HiddenColumn, ScopedRead, Scoped, ScopedJoin, ScopedCorrelation, Scope, Edge, Analysis }

import { isRowsRead, type Catalog, type Column, type Table } from '../core/catalog.js'
import type { Node } from '../core/tree.js'
import { hasCanonicalText, type ValueType } from '../core/types.js'
import type { TableSet } from '../core/vocabulary.js'
import { aliasesOf, columnOf, resolveColumn, sortExpressions } from './columns.js'
import { rowScope, type Condition } from './condition.js'
import { Operands, type Operand } from './operands.js'
import { analyzeSelect } from './scopes.js'
import type { TallyShape } from './tally/shape.js'
import { typeOf, valueOf, type Value } from './values.js'

/** What a `SELECT` reads, from its text alone: one entry per table occurrence, and how to bound it by its result
 *  (`instrument()`). */
type ReadShape = {
  aliases: Alias[]
  /** Tables read without a known filter: views' tables, row-level security policies' tables, user functions. */
  alsoReads: TableSet
  /** Expressions appended to the select list, each in its text form (`Dialect.text()`). */
  hiddenColumns: HiddenColumn[]
  /** For a set operation: each branch's own hidden columns, inserted before its `FROM` (a byte offset). */
  hiddenAt?: { from: number; columns: string[] }[]
  /** A query to run right after the read, on its connection, with the read's parameters at `params`: a tally's
   *  counts, or the join seeds of an empty result (which has no row to carry them). */
  state?: { text: string; params: number[]; onlyWhenEmpty: boolean }
  tally?: TallyShape
  limit?: Bound
  offset?: Bound
  /** The parameters and constants the statement's predicates compare columns with (`Operands`), and the query giving
   *  their values, with the read's parameters at `params`, and whether another connection may give others. */
  operands: Operand[]
  operandQuery?: { text: string; params: number[]; perConnection: boolean }
  /** `undefined`: the order is unknown: no `ORDER BY`, or one by what the matcher doesn't compute. */
  sort?: SortKey[]
  /** A `SELECT DISTINCT` of one table's columns: each result row carries those columns and how many rows have them. */
  distinct?: { columns: { column: Column; hidden: number }[]; countHidden: number }
}

/** `column`: the column whose values it holds, which keys them; `undefined` for a count or a seed. */
type HiddenColumn = { expression: string; column: Column | undefined }

/** A table occurrence of the read, by how a change to its rows may alter the result. */
type Alias = TopAlias | ChildAlias | ExistsAlias | AntiAlias | (AliasOf & { role: 'other' })

type AliasOf = {
  name: string
  table: Table
  /** The table's columns by the names the statement has for them: those a view or a subquery lists, as it names them. */
  columns: ReadonlyMap<string, Column>
  /** On the null-extended side of an outer join: its rows don't decide which rows of the other side appear. */
  nullable: boolean
  /** True on every row that can be part of the result (conditions on this table alone). */
  condition: Condition
  routes: Route[]
  /** The columns the statement uses, every one for `*` or a whole-row reference. */
  referenced: ReadonlySet<string>
}

/** In the outer `FROM` of a read returning rows. */
type TopAlias = AliasOf & {
  role: 'top'
  /** Its primary key's columns, and the hidden columns holding them; none for a `SELECT DISTINCT`. */
  primaryKey: { column: Column; hidden: number }[]
  /** On the null-extended side: the outer rows it attaches to. */
  partners: Correlation[]
  /** The rows of other tables each of its result rows needs. */
  joins: Join[]
  /** The hidden columns listing its `column` values for the joins of other tables (`Join.seed`). */
  seeds: { column: Column; seed: number }[]
}

/** In a subquery that only fills columns of the outer rows (a relational include), tied to an outer row by
 *  `correlations`. */
type ChildAlias = AliasOf & { role: 'child'; correlations: Correlation[] }

/** The table of an `EXISTS` filtering the outer rows, tied to them by `correlation`; each result row carries how many
 *  rows it finds for it (`countHidden`). */
type ExistsAlias = AliasOf & { role: 'exists'; correlation: Correlation; countHidden: number }

/** The table of a `NOT EXISTS` filtering the outer rows, tied to them by `correlation`. */
type AntiAlias = AliasOf & { role: 'anti'; correlation: Correlation }

/** `column = partner.partnerColumn` holds on every result row, and the partner is an inner join or an `EXISTS`. */
type Join = {
  column: Column
  partnerColumn: Column
  /** For a `top` partner: the hidden column holding `partnerColumn`. */
  hidden: number | undefined
  /** For a `top` partner its routes filter: the hidden column listing, as a JSON array, the `partnerColumn` values of
   *  the rows they allow; more than `SEED_LIMIT` aren't kept. */
  seed: number | undefined
}

/** `column = parent.parentColumn`, with `hidden` the hidden column holding `parentColumn`. */
type Correlation = { column: Column; parentColumn: Column; hidden: number }

/** `column = value` or `column IN (values)`, or `column = ANY(operand)`: a row whose value isn't listed can't be part of
 *  the result. `derived`: from another table's route, through a join. */
type Route =
  | { kind: 'values'; column: Column; values: Value[]; derived: boolean }
  | { kind: 'anyOf'; column: Column; anyOf: number; derived: boolean }

/** A `LIMIT` or `OFFSET`: a parameter, a constant, or an expression. */
type Bound = { kind: 'param'; index: number } | { kind: 'const'; text: string } | { kind: 'unknown' }

/** `value`, of `type`, of a row of `alias`; `reads`: the columns it's computed from, and the hidden columns holding them. */
type SortKey = Omit<ScopedSortKey, 'alias' | 'reads'> & { alias: Alias; reads: { column: Column; hidden: number }[] }

/** What the scopes of a `SELECT` tell, before `instrument()` bounds it by its result. */
type ScopedRead = {
  select: Node
  /** The statement's text, when it is the whole text sent. */
  text: string | undefined
  catalog: Catalog
  aliases: Scoped[]
  alsoReads: TableSet
  operands: Operands
  /** A read returning rows of its tables; `undefined` for any other. */
  rows:
    | {
        sort: ScopedSortKey[] | undefined
        /** A `SELECT DISTINCT`'s columns. */
        distinct: Column[] | undefined
        limit: Bound | undefined
        offset: Bound | undefined
      }
    | undefined
  /** The one table a plain `SELECT` reads, without subqueries or functions in its `FROM` (`TallyContext.tableOf()`). */
  tableOf: (select: Node) => Scoped | undefined
  /** The column of that table `ref` names. */
  columnOf: (select: Node, ref: Node) => Column | undefined
}

type ScopedSortKey = {
  value: Value
  type: ValueType
  alias: Scoped
  reads: Column[]
  descending: boolean
  nullsFirst: boolean
}

/** A table occurrence as the scopes find it: its role may change until the whole statement is analyzed. */
type Scoped = Omit<AliasOf, 'referenced'> & {
  /** Read through a view, whose table the app itself may not be allowed to read. */
  isView?: boolean
  referenced: Set<string>
  role: Alias['role']
  /** For `child` and `exists` (one): the outer rows it is tied to. */
  correlations: ScopedCorrelation[]
  /** For `top`: as `TopAlias`. */
  partners: ScopedCorrelation[]
  joins: ScopedJoin[]
  /** For `exists`: the query counting the rows it finds for an outer row, as text. */
  countQuery?: string
}

type ScopedJoin = { column: Column; partner: Scoped; partnerColumn: Column }

type ScopedCorrelation = { column: Column; parent: Scoped; parentColumn: Column }

type Scope = {
  parent: Scope | undefined
  /** The tables in `FROM`, those a view or a subquery only filters among them (`pullUp()`), by name. */
  aliases: Map<string, Scoped>
  /** The other names in `FROM`: subqueries, functions, CTEs. Their columns are unknown here. */
  opaque: Set<string>
  /** The `WITH` query this scope names to those in it; `select`: one whose select list names its columns. */
  cte?: { name: string; select?: Node | undefined }
  outputOnly: boolean
  /** In a view's query, which reads its tables as the view's owner. */
  inView: boolean
  /** Equalities tying an alias of this scope to another, of this scope or an outer one. */
  edges: Edge[]
}

/** `alias.column = other.otherColumn` holds on every row of `alias` that can be part of the result. */
type Edge = { alias: Scoped; column: Column; other: Scoped; otherColumn: Column }

type Analysis = {
  catalog: Catalog
  /** The `search_path` of the session sending the statement; `undefined` when unknown. */
  searchPath: readonly string[] | undefined
  aliases: Scoped[]
  alsoReads: Set<string> | 'all'
  /** The statement's text, when it is the whole text sent. */
  text: string | undefined
  /** The scope of each plain `SELECT` analyzed. */
  scopes: Map<Node, Scope>
  operands: Operands
}

/** `text`: the statement's text, when it is the whole text sent. */
function analyzeRead(
  select: Node,
  { catalog, searchPath, text }: { catalog: Catalog; searchPath: readonly string[] | undefined; text?: string },
): ScopedRead {
  const analysis: Analysis = {
    catalog,
    searchPath,
    aliases: [],
    alsoReads: new Set(),
    text,
    scopes: new Map(),
    operands: new Operands(catalog),
  }
  const top = analyzeSelect(select, undefined, analysis, { top: true, outputOnly: false })
  const rows = top && rowsOf(select, top, analysis)
  // Any other read is a tally (`analyzeTally()`), or changed by any write to a matching row.
  if (!rows) for (const alias of analysis.aliases) alias.role = 'other'
  const tableOf = (select: Node) => onlyTableOf(select, analysis.scopes.get(select))
  return {
    select,
    text,
    catalog,
    aliases: analysis.aliases,
    alsoReads: analysis.alsoReads,
    operands: analysis.operands,
    rows,
    tableOf,
    columnOf: (select, ref) => {
      const scope = analysis.scopes.get(select)
      const alias = onlyTableOf(select, scope)
      if (!alias || !scope) return undefined
      return columnOf(alias, ref, scope)
    },
  }
}

/** How a `SELECT` returning rows of its tables sorts and bounds them; `undefined` for any other. */
function rowsOf(select: Node, top: Scope, analysis: Analysis): ScopedRead['rows'] {
  if (!isRowsRead(select, analysis.catalog)) return undefined
  let distinct: Column[] | undefined
  if (select.distinctClause) {
    distinct = distinctColumns(select, top, analysis)
    if (!distinct) return undefined
  }
  return {
    sort: sortKeys(select, top, analysis.operands),
    distinct,
    limit: limitValue(select.limitCount),
    offset: limitValue(select.limitOffset),
  }
}

/** The one table of a plain `SELECT` analyzed in `scope`, its `FROM` naming that table alone. */
function onlyTableOf(select: Node, scope: Scope | undefined): Scoped | undefined {
  if (scope?.aliases.size !== 1 || scope.opaque.size > 0) return undefined
  const [item, ...more] = (select.fromClause ?? []) as Node[]
  if (!item?.RangeVar || more.length > 0) return undefined
  return [...scope.aliases.values()][0]
}

/** The columns of a plain `SELECT DISTINCT` listing only columns of its one table, each with one text per value: the
 *  hidden columns are part of each output row, and rows the database calls equal must stay equal (`1.0` and `1.00`,
 *  'bb' and 'BB' under `NOCASE`). */
function distinctColumns(select: Node, top: Scope, analysis: Analysis): Column[] | undefined {
  const [alias, ...others] = analysis.aliases
  if (!alias || others.length > 0 || top.aliases.get(alias.name) !== alias || top.opaque.size > 0) return
  if (Object.keys(select.distinctClause[0]).length > 0) return
  const columns: Column[] = []
  for (const target of select.targetList as Node[]) {
    const ref = target.ResTarget.val
    if (!ref.ColumnRef) return undefined
    if (ref.ColumnRef.fields.at(-1).A_Star) {
      columns.push(...alias.columns.values())
      continue
    }
    const found = resolveColumn(ref, top)
    if (found?.alias !== alias) return undefined
    columns.push(found.column)
  }
  // An order by another column would be a hidden column too: part of each output row, telling apart equal rows.
  for (const expression of sortExpressions(select, top)) {
    const found = expression?.ColumnRef && resolveColumn(expression, top)
    if (found?.alias !== alias || !columns.includes(found.column)) return undefined
  }
  if (!columns.every(hasCanonicalText)) return undefined
  return columns
}

// ── Result keys ──

function limitValue(node: Node | undefined): Bound | undefined {
  if (!node || node.A_Const?.isnull) return undefined
  if (node.ParamRef) return { kind: 'param', index: node.ParamRef.number - 1 }
  if (node.A_Const?.ival) return { kind: 'const', text: String(node.A_Const.ival.ival ?? 0) }
  return { kind: 'unknown' }
}

function sortKeys(select: Node, scope: Scope, operands: Operands): ScopedSortKey[] | undefined {
  // Without `ORDER BY` the database returns the rows in any order.
  if (!select.sortClause) return undefined
  const keys: ScopedSortKey[] = []
  const expressions = sortExpressions(select, scope)
  for (const [i, item] of (select.sortClause as Node[]).entries()) {
    const sortBy = item.SortBy
    const sorted = !sortBy.useOp && sortValue(expressions[i], scope, operands)
    if (!sorted) return undefined
    const descending = sortBy.sortby_dir === 'SORTBY_DESC'
    keys.push({ ...sorted, descending, nullsFirst: sortsNullsFirst(sortBy.sortby_nulls, descending) })
  }
  return keys
}

/** Without `NULLS FIRST` or `NULLS LAST`, a `NULL` sorts above every value. */
function sortsNullsFirst(nulls: string, descending: boolean): boolean {
  if (nulls === 'SORTBY_NULLS_DEFAULT') return descending
  return nulls === 'SORTBY_NULLS_FIRST'
}

/** What an `ORDER BY` item sorts by (`sortExpressions()`), when the matcher computes it from a row of one table. */
function sortValue(
  expression: Node | undefined,
  scope: Scope,
  operands: Operands,
): Pick<ScopedSortKey, 'value' | 'type' | 'alias' | 'reads'> | undefined {
  if (!expression) return undefined
  const [alias, ...others] = aliasesOf(expression, scope)
  if (!alias || others.length > 0 || scope.aliases.get(alias.name) !== alias) return undefined
  const reads = new Set<Column>()
  const resolve = (ref: Node) => {
    const column = resolveColumn(ref, scope)?.column
    if (column) reads.add(column)
    return column
  }
  const value = valueOf(expression, rowScope(resolve, operands))
  const type = typeOf(value)
  return type && { value, type, alias, reads: [...reads] }
}
