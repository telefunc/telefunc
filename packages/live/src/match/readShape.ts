export { analyzeRead }
export type { ReadShape, Alias, TopAlias, ChildAlias, ExistsAlias, AntiAlias, Join, Correlation, Route, SortKey, Bound }
export type { HiddenColumn, ScopedRead, Scoped, ScopedJoin, ScopedCorrelation, Scope, Lineage, Edge, Analysis }

import type { Catalog, Column, Table } from '../core/catalog.js'
import { isAggregateCall, names, walk, type Node } from '../core/tree.js'
import { hasCanonicalText } from '../core/types.js'
import type { TableSet } from '../core/vocabulary.js'
import type { Condition, ValueSource } from './condition.js'
import { resolveColumn } from './filters.js'
import { Operands, type Operand } from './operands.js'
import { analyzeSelect } from './scopes.js'
import type { TallyShape } from './tallyShape.js'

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
  /** `undefined`: the order is unknown (no `ORDER BY`), or can't be evaluated on a row (an expression, or columns of
   *  several tables). */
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
  /** On the null-extended side of an outer join: its rows don't decide which rows of the other side appear. */
  nullable: boolean
  /** True on every row that can be part of the result (conditions on this table alone). */
  condition: Condition
  routes: Route[]
  /** The columns the statement uses; `all` for `*` or a whole-row reference. */
  referenced: ReadonlySet<string> | 'all'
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
  /** A foreign key of the partner table references `column`: a row just inserted has no partner yet. */
  referenced: boolean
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
  | { kind: 'values'; column: Column; values: ValueSource[]; derived: boolean }
  | { kind: 'anyOf'; column: Column; anyOf: number; derived: boolean }

/** A `LIMIT` or `OFFSET`: a parameter, a constant, or an expression. */
type Bound = { kind: 'param'; index: number } | { kind: 'const'; text: string } | { kind: 'unknown' }

type SortKey = { column: Column; alias: Alias; descending: boolean; nullsFirst: boolean; hidden: number }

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

type ScopedSortKey = { column: Column; alias: Scoped; descending: boolean; nullsFirst: boolean }

/** A table occurrence as the scopes find it: its role may change until the whole statement is analyzed. */
type Scoped = Omit<AliasOf, 'referenced'> & {
  referenced: Set<string> | 'all'
  role: Alias['role']
  /** For `child` and `exists` (one): the outer rows it is tied to. */
  correlations: ScopedCorrelation[]
  /** For `top`: as `TopAlias`. */
  partners: ScopedCorrelation[]
  joins: ScopedJoin[]
  /** For `exists`: the query counting the rows it finds for an outer row. */
  countQuery?: string
}

type ScopedJoin = { column: Column; partner: Scoped; partnerColumn: Column; referenced: boolean }

type ScopedCorrelation = { column: Column; parent: Scoped; parentColumn: Column }

type Scope = {
  parent: Scope | undefined
  aliases: Map<string, Scoped>
  /** Names in `FROM` that aren't tables: subqueries, functions, CTEs. Their columns are unknown here. */
  opaque: Set<string>
  /** Subqueries in `FROM` listing columns of one table they filter (`pullUp()`), by name. */
  lineages: Map<string, Lineage>
  ctes: Set<string>
  outputOnly: boolean
  /** Equalities tying an alias of this scope to another, of this scope or an outer one. */
  edges: Edge[]
}

/** A subquery's rows as rows of the one table it reads, `alias`: `columns` are the table's columns by the names the
 *  subquery gives them. */
type Lineage = { alias: Scoped; columns: Map<string, Column> }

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
  const returnsRows = top && isRowsRead(select, catalog)
  const distinct = returnsRows && select.distinctClause ? distinctColumns(select, top, analysis) : undefined
  const rows = returnsRows && (!select.distinctClause || distinct) ? top : undefined
  if (!rows) for (const alias of analysis.aliases) alias.role = 'other'
  const tableOf = (select: Node) => onlyTableOf(select, analysis.scopes.get(select))
  return {
    select,
    text,
    catalog,
    aliases: analysis.aliases,
    alsoReads: analysis.alsoReads,
    operands: analysis.operands,
    rows: rows && {
      sort: sortKeys(select, rows),
      distinct,
      limit: limitValue(select.limitCount),
      offset: limitValue(select.limitOffset),
    },
    tableOf,
    columnOf: (select, ref) => {
      const alias = tableOf(select)
      const found = alias && resolveColumn(ref, analysis.scopes.get(select)!)
      return alias && found?.alias === alias ? found.column : undefined
    },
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
  const [alias] = analysis.aliases
  if (analysis.aliases.length !== 1 || top.aliases.get(alias!.name) !== alias || top.opaque.size > 0) return
  if (Object.keys(select.distinctClause[0]).length > 0) return
  const columns: Column[] = []
  for (const target of select.targetList as Node[]) {
    const ref = target.ResTarget.val
    if (!ref.ColumnRef) return undefined
    if (ref.ColumnRef.fields.at(-1).A_Star) {
      columns.push(...alias!.table.columns)
      continue
    }
    const found = resolveColumn(ref, top)
    if (found?.alias !== alias) return undefined
    columns.push(found!.column)
  }
  return columns.every(hasCanonicalText) ? columns : undefined
}

// ── Result keys ──

/** Whether a plain `SELECT` returns rows of its tables: it neither groups nor aggregates them, nor calls a window
 *  function. Any other read is a tally (`analyzeTally()`), or changed by any write to a matching row. */
function isRowsRead(select: Node, catalog: Pick<Catalog, 'aggregates'>): boolean {
  if (select.groupClause || select.havingClause || select.windowClause) return false
  let rows = true
  walk(select.targetList, (key, value) => {
    if (key === 'FuncCall' && (value.over || isAggregateCall(value, catalog.aggregates))) rows = false
    return key !== 'SubLink'
  })
  return rows
}

function limitValue(node: Node | undefined): Bound | undefined {
  if (!node || node.A_Const?.isnull) return undefined
  if (node.ParamRef) return { kind: 'param', index: node.ParamRef.number - 1 }
  if (node.A_Const?.ival) return { kind: 'const', text: String(node.A_Const.ival.ival ?? 0) }
  return { kind: 'unknown' }
}

function sortKeys(select: Node, scope: Scope): ScopedSortKey[] | undefined {
  // Without `ORDER BY` the database returns the rows in any order.
  if (!select.sortClause) return undefined
  const keys: ScopedSortKey[] = []
  for (const item of select.sortClause as Node[]) {
    const sortBy = item.SortBy
    const found = sortColumn(sortBy.node, select, scope)
    // A pulled up subquery's table can't be named in the select list.
    if (!found || sortBy.useOp || scope.aliases.get(found.alias.name) !== found.alias) return undefined
    const descending = sortBy.sortby_dir === 'SORTBY_DESC'
    const nullsFirst =
      sortBy.sortby_nulls === 'SORTBY_NULLS_DEFAULT' ? descending : sortBy.sortby_nulls === 'SORTBY_NULLS_FIRST'
    keys.push({ ...found, descending, nullsFirst })
  }
  return keys
}

function sortColumn(node: Node, select: Node, scope: Scope): { alias: Scoped; column: Column } | undefined {
  const targets = (select.targetList ?? []) as Node[]
  if (node.A_Const?.ival) {
    const listed = targets.slice(0, node.A_Const.ival.ival ?? 0)
    // A `*` lists as many columns as its table has: the position counts them.
    if (listed.some((t) => t.ResTarget.val.ColumnRef?.fields.at(-1).A_Star)) return undefined
    const target = listed.at(-1)?.ResTarget
    return target?.val.ColumnRef ? resolveColumn(target.val, scope) : undefined
  }
  if (!node.ColumnRef) return undefined
  const fields = names(node.ColumnRef.fields)
  if (fields.length === 1) {
    const target = targets.find((t) => t.ResTarget.name === fields[0])?.ResTarget
    if (target) return target.val.ColumnRef ? resolveColumn(target.val, scope) : undefined
  }
  return resolveColumn(node, scope)
}
