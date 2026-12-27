export { Lowering, identifier, objectName, lastName, variant, writeTarget, CannotLower, AGGREGATES }

import { comparison, walk, type Node } from '../../core/tree.js'
import { foldAscii } from '../../core/collation.js'
import { assert } from '../../util/assert.js'
import type { Ast, Parsed, Span } from './parser.js'

const NUMBERED_PARAM = /^\?\d+$/
const INTEGER = /^-?\d+$/

/** A construct the lowering doesn't know: the statement is read as reading, or writing, anything. */
class CannotLower extends Error {}

/**
 * Lowers a SQLite query, as sqlparser-rs reads it, into the Postgres parse tree the matcher reads (`SelectStmt`). A
 * construct maps to the Postgres node that means the same, and one whose meaning differs (a cast, scalar `max(a, b)`,
 * …) to a call of a function the catalog doesn't know, which the matcher can't evaluate: its column references still
 * count as read. Any other construct throws `CannotLower`.
 *
 * | SQLite | Postgres node | Why it means the same |
 * |---|---|---|
 * | `x LIKE p`, `x NOT LIKE p` | `A_Expr AEXPR_ILIKE` | SQLite's `LIKE` ignores ASCII case (the matcher folds ASCII only) |
 * | `ORDER BY x [ASC]`, `ORDER BY x DESC` | `SortBy` with `SORTBY_NULLS_FIRST`, `SORTBY_NULLS_LAST` | SQLite sorts `NULL` first |
 * | `a op b op c` (compound) | `SelectStmt` nested to the left | SQLite runs compound operators from left to right |
 * | `total(x)`, `group_concat`, `json_group_array`, `json_group_object` | `sum`, `string_agg`, `json_agg`, `json_object_agg` | aggregates |
 * | `f(x ORDER BY y)` | `FuncCall` with `agg_order` | an aggregate's own order |
 * | `max(a, b, …)`, `min(a, b, …)` | an unknown function | scalar functions on SQLite |
 * | `"name"`, `` `name` ``, `[name]`, `name` | `ColumnRef`, `RangeVar` with the name in ASCII lower case | SQLite names ignore ASCII case |
 */
class Lowering {
  /** The statement's text: the matcher finds a table's `FROM` clause and a subquery's parentheses in it. */
  readonly text: string
  private readonly offsetOf: Parsed['offsetOf']

  constructor(text: string, { offsetOf }: Parsed) {
    this.text = text
    this.offsetOf = offsetOf
  }

  query(query: Ast): Node {
    const tree = this.setExpression(query.body)
    if (query.with) {
      tree.withClause = {
        recursive: query.with.recursive === true,
        ctes: (query.with.cte_tables as Ast[]).map((cte) => {
          const aliascolnames = ((cte.alias.columns ?? []) as Ast[]).map((c) => ({
            String: { sval: identifier(c.name) },
          }))
          const ctequery = { SelectStmt: this.query(cte.query) }
          return { CommonTableExpr: { ctename: identifier(cte.alias.name), aliascolnames, ctequery } }
        }),
      }
    }
    const orderBy = query.order_by?.kind?.Expressions as Ast[] | undefined
    if (query.order_by && !orderBy) throw new CannotLower('order by')
    if (orderBy) tree.sortClause = orderBy.map((o) => this.sortBy(o))
    if (query.limit_clause) this.limit(tree, query.limit_clause)
    for (const other of ['fetch', 'for_clause', 'settings', 'format_clause', 'locks', 'pipe_operators'])
      if (present(query[other])) throw new CannotLower(other)
    return tree
  }

  /** `a op b op c`: SQLite runs it from the left, whatever the parser nested. */
  private setExpression(body: Ast): Node {
    const branches: Ast[] = []
    const operators: Ast[] = []
    const flatten = (node: Ast) => {
      if (!node.SetOperation) return void branches.push(node)
      flatten(node.SetOperation.left)
      operators.push(node.SetOperation)
      flatten(node.SetOperation.right)
    }
    flatten(body)
    const [first, ...rest] = branches
    assert(first)
    let tree = this.branch(first)
    operators.forEach((operation, i) => {
      const op = SET_OPERATIONS[operation.op]
      const quantifier = operation.set_quantifier
      if (!op || (quantifier !== 'None' && quantifier !== 'All')) throw new CannotLower(operation.op)
      const right = rest[i]
      assert(right)
      // spellcheck-ignore: `larg` and `rarg` are the parse tree's names
      tree = { op, all: quantifier === 'All', larg: tree, rarg: this.branch(right) }
    })
    return tree
  }

  private branch(body: Ast): Node {
    if (body.Query) return this.query(body.Query)
    if (body.Values) {
      const rows = body.Values.rows as Ast[]
      const valuesLists = rows.map((row) => ({
        List: { items: (row.content as Ast[]).map((e) => this.expression(e)) },
      }))
      return { op: 'SETOP_NONE', valuesLists }
    }
    if (!body.Select) throw new CannotLower(Object.keys(body)[0])
    return this.select(body.Select)
  }

  private select(select: Ast): Node {
    const tree: Node = { op: 'SETOP_NONE' }
    if (select.distinct === 'Distinct') tree.distinctClause = [{}]
    else if (select.distinct && select.distinct !== 'All') throw new CannotLower('distinct on')
    tree.targetList = (select.projection as Ast[]).map((item) => this.target(item))
    if (select.from?.length) tree.fromClause = (select.from as Ast[]).map((f) => this.tableWithJoins(f))
    if (select.selection) tree.whereClause = this.expression(select.selection)
    const groupBy = select.group_by?.Expressions as [Ast[], Ast[]] | undefined
    if (!groupBy || groupBy[1].length > 0) throw new CannotLower('group by')
    if (groupBy[0].length > 0) tree.groupClause = groupBy[0].map((e) => this.expression(e))
    if (select.having) tree.havingClause = this.expression(select.having)
    if (select.named_window?.length)
      tree.windowClause = (select.named_window as [Ast, Ast][]).map(([name, window]) => ({
        WindowDef: { name: identifier(name), ...this.window(window) },
      }))
    for (const other of SELECT_CLAUSES) if (present(select[other])) throw new CannotLower(other)
    return tree
  }

  private target(item: Ast): Node {
    if (item.UnnamedExpr) return { ResTarget: { val: this.expression(item.UnnamedExpr) } }
    if (item.ExprWithAlias)
      return {
        ResTarget: { name: identifier(item.ExprWithAlias.alias), val: this.expression(item.ExprWithAlias.expr) },
      }
    if (item.Wildcard) return { ResTarget: { val: { ColumnRef: { fields: [{ A_Star: {} }] } } } }
    if (item.QualifiedWildcard?.[0]?.ObjectName) {
      const fields = objectName(item.QualifiedWildcard[0].ObjectName).map((sval) => ({ String: { sval } }))
      return { ResTarget: { val: { ColumnRef: { fields: [...fields, { A_Star: {} }] } } } }
    }
    throw new CannotLower('select item')
  }

  private tableWithJoins(table: Ast): Node {
    let tree = this.fromItem(table.relation)
    for (const join of table.joins as Ast[]) {
      const [kind, constraint] = variant(join.join_operator)
      const jointype = JOINS[kind]
      if (!jointype || join.global) throw new CannotLower(kind)
      // spellcheck-ignore: `larg` and `rarg` are the parse tree's names
      const node: Node = { jointype, larg: tree, rarg: this.fromItem(join.relation) }
      if (constraint?.On) node.quals = this.expression(constraint.On)
      else if (constraint?.Using)
        node.usingClause = (constraint.Using as Ast[][]).map((name) => ({ String: { sval: lastName(name) } }))
      else if (constraint === 'Natural') node.isNatural = true
      else if (constraint !== 'None' && constraint !== undefined) throw new CannotLower('join constraint')
      tree = { JoinExpr: node }
    }
    return tree
  }

  private fromItem(relation: Ast): Node {
    if (relation.Table) {
      const table = relation.Table
      if (table.alias?.columns?.length) throw new CannotLower('column aliases')
      const alias = table.alias ? { alias: { aliasname: identifier(table.alias.name) } } : {}
      // A table-valued function: its rows aren't a table's.
      if (table.args) {
        const call = this.call(table.name, (table.args.args ?? []) as Ast[])
        return { RangeFunction: { functions: [call], ...alias } }
      }
      const name = objectName(table.name)
      if (name.length > 2) throw new CannotLower('table name')
      const location = this.offsetOf(firstIdentifier(table.name).span.start)
      const schema = name.length === 2 ? { schemaname: name[0] } : {}
      return { RangeVar: { ...schema, relname: name.at(-1), location, ...alias } }
    }
    if (relation.Derived) {
      const { subquery, alias, lateral } = relation.Derived
      if (alias?.columns?.length) throw new CannotLower('column aliases')
      const subselect: Node = { lateral: lateral === true, subquery: { SelectStmt: this.query(subquery) } }
      return { RangeSubselect: alias ? { ...subselect, alias: { aliasname: identifier(alias.name) } } : subselect }
    }
    if (relation.NestedJoin && !relation.NestedJoin.alias)
      return this.tableWithJoins(relation.NestedJoin.table_with_joins)
    throw new CannotLower(Object.keys(relation)[0])
  }

  private sortBy(order: Ast): Node {
    if (order.with_fill) throw new CannotLower('with fill')
    const descending = order.options?.sort === 'Desc'
    // SQLite sorts `NULL` before every value.
    const nullsFirst = order.options?.nulls_first ?? !descending
    return {
      SortBy: {
        node: this.expression(order.expr),
        sortby_dir: descending ? 'SORTBY_DESC' : 'SORTBY_ASC',
        sortby_nulls: nullsFirst ? 'SORTBY_NULLS_FIRST' : 'SORTBY_NULLS_LAST',
      },
    }
  }

  private limit(tree: Node, clause: Ast): void {
    const { LimitOffset, OffsetCommaLimit } = clause
    if (LimitOffset?.limit_by?.length) throw new CannotLower('limit by')
    const limit = LimitOffset?.limit ?? OffsetCommaLimit?.limit
    const offset = LimitOffset?.offset?.value ?? OffsetCommaLimit?.offset
    if (!LimitOffset && !OffsetCommaLimit) throw new CannotLower('limit')
    if (limit) tree.limitCount = this.expression(limit)
    if (offset) tree.limitOffset = this.expression(offset)
  }

  expression(expr: Ast): Node {
    const [kind, value] = variant(expr)
    switch (kind) {
      case 'Identifier':
        return { ColumnRef: { fields: [{ String: { sval: identifier(value) } }] } }
      case 'CompoundIdentifier':
        return { ColumnRef: { fields: (value as Ast[]).map((part) => ({ String: { sval: identifier(part) } })) } }
      case 'Value':
        return this.value(value.value)
      case 'Nested':
        return this.expression(value)
      case 'UnaryOp':
        return this.unary(value)
      case 'BinaryOp':
        return this.binary(value)
      case 'IsNull':
      case 'IsNotNull':
        return {
          NullTest: { arg: this.expression(value), nulltesttype: kind === 'IsNull' ? 'IS_NULL' : 'IS_NOT_NULL' },
        }
      case 'IsTrue':
      case 'IsNotTrue':
      case 'IsFalse':
      case 'IsNotFalse':
        return { BooleanTest: { arg: this.expression(value), booltesttype: BOOLEAN_TESTS[kind] } }
      case 'IsDistinctFrom':
      case 'IsNotDistinctFrom': {
        const kindOf = kind === 'IsDistinctFrom' ? 'AEXPR_DISTINCT' : 'AEXPR_NOT_DISTINCT'
        return comparison(kindOf, '=', this.expression(value[0]), this.expression(value[1]))
      }
      case 'InList': {
        // SQLite compares each as `+item`: a column's value without its affinity or collation.
        const items = (value.list as Ast[]).map((e) => withoutAffinity(this.expression(e)))
        return comparison('AEXPR_IN', value.negated ? '<>' : '=', this.expression(value.expr), { List: { items } })
      }
      case 'InSubquery': {
        const any = this.sublink('ANY_SUBLINK', value.subquery, this.expression(value.expr))
        return value.negated ? not(any) : any
      }
      case 'Between': {
        const bounds = { List: { items: [this.expression(value.low), this.expression(value.high)] } }
        const kindOf = value.negated ? 'AEXPR_NOT_BETWEEN' : 'AEXPR_BETWEEN'
        return comparison(kindOf, 'BETWEEN', this.expression(value.expr), bounds)
      }
      case 'Like':
        return this.like(value)
      case 'Function':
        return this.function(value)
      case 'Exists': {
        const exists = this.sublink('EXISTS_SUBLINK', value.subquery)
        return value.negated ? not(exists) : exists
      }
      case 'Subquery':
        return this.sublink('EXPR_SUBLINK', value)
      case 'Cast':
        return this.unknown('cast', [value.expr])
      case 'Collate':
        return {
          CollateClause: {
            arg: this.expression(value.expr),
            collname: [{ String: { sval: lastName(value.collation) } }],
          },
        }
      case 'Case':
        return this.case(value)
      case 'Tuple':
        return { RowExpr: { args: (value as Ast[]).map((e) => this.expression(e)) } }
      // `NOT GLOB`, as the parser reads it.
      case 'RLike':
        return not(callOf('glob', [this.expression(value.expr), this.expression(value.pattern)]))
      case 'Trim':
        return callOf('trim', this.expressions([value.expr, ...(value.trim_characters ?? [])]))
      case 'Substring':
        return callOf('substr', this.expressions([value.expr, value.substring_from, value.substring_for]))
      case 'Ceil':
      case 'Floor':
        return callOf(kind.toLowerCase(), [this.expression(value.expr)])
      default:
        throw new CannotLower(kind)
    }
  }

  /** Those of `list` the statement has. */
  private expressions(list: (Ast | null | undefined)[]): Node[] {
    return list.flatMap((expr) => (expr ? this.expression(expr) : []))
  }

  private unary(value: Ast): Node {
    if (value.op === 'Not') return not(this.expression(value.expr))
    const number = value.expr.Value?.value?.Number
    if (value.op === 'Minus' && number) return this.number(`-${number[0]}`)
    if (value.op === 'Minus') return comparison('AEXPR_OP', '-', undefined, this.expression(value.expr))
    return this.unknown(value.op, [value.expr])
  }

  private like(value: Ast): Node {
    if (value.any) throw new CannotLower('like any')
    // As Postgres's parser reads `LIKE p ESCAPE e`.
    const pattern = value.escape_char
      ? callOf(
          'like_escape',
          [value.pattern, value.escape_char].map((e) => this.expression(e)),
        )
      : this.expression(value.pattern)
    return comparison('AEXPR_ILIKE', value.negated ? '!~~*' : '~~*', this.expression(value.expr), pattern)
  }

  private value(value: Ast | string): Node {
    if (value === 'Null') return { A_Const: { isnull: true } }
    const [kind, inner] = variant(value)
    switch (kind) {
      case 'Placeholder':
        if (!NUMBERED_PARAM.test(inner)) throw new CannotLower('parameter')
        return { ParamRef: { number: Number(inner.slice(1)) } }
      case 'Number':
        return this.number(inner[0])
      case 'SingleQuotedString':
        return { A_Const: { sval: { sval: inner } } }
      case 'Boolean':
        // SQLite's `TRUE` and `FALSE` are the integers 1 and 0.
        return { A_Const: { ival: { ival: inner ? 1 : 0 } } }
      case 'HexStringLiteral':
        return this.unknown('blob', [])
      default:
        throw new CannotLower(kind)
    }
  }

  private number(text: string): Node {
    const integer = INTEGER.test(text) && Number.isSafeInteger(Number(text))
    return integer ? { A_Const: { ival: { ival: Number(text) } } } : { A_Const: { fval: { fval: text } } }
  }

  private binary({ left, op, right }: Ast): Node {
    if (op === 'And' || op === 'Or')
      return { BoolExpr: { boolop: `${op.toUpperCase()}_EXPR`, args: [this.expression(left), this.expression(right)] } }
    const operator = OPERATORS[op]
    if (operator) return comparison('AEXPR_OP', operator, this.expression(left), this.expression(right))
    if (op === 'Glob') return callOf('glob', [this.expression(left), this.expression(right)])
    return this.unknown(op, [left, right])
  }

  private case({ operand, conditions, else_result }: Ast): Node {
    const whens = (conditions as Ast[]).map(({ condition, result }) => ({
      CaseWhen: { expr: this.expression(condition), result: this.expression(result) },
    }))
    return caseOf({
      ...(operand && { arg: this.expression(operand) }),
      args: whens,
      ...(else_result && { defresult: this.expression(else_result) }),
    })
  }

  private function(call: Ast): Node {
    if (call.parameters !== 'None' || call.null_treatment || call.within_group?.length) throw new CannotLower('call')
    const list = call.args === 'None' ? { args: [] } : call.args.List
    // An aggregate's own `ORDER BY` (`json_group_array(x ORDER BY y)`) is the only clause SQLite has there.
    const clauses = (list?.clauses ?? []) as Ast[]
    if (!list || clauses.some((clause) => !clause.OrderBy)) throw new CannotLower('function arguments')
    const node = this.call(call.name, list.args as Ast[])
    if (list.duplicate_treatment === 'Distinct') node.FuncCall.agg_distinct = true
    else if (list.duplicate_treatment) throw new CannotLower('function arguments')
    const order = clauses.flatMap((clause) => clause.OrderBy as Ast[])
    if (order.length > 0) node.FuncCall.agg_order = order.map((o) => this.sortBy(o))
    if (call.filter) node.FuncCall.agg_filter = this.expression(call.filter)
    if (call.over) node.FuncCall.over = this.window(call.over)
    return node
  }

  /** A window, of `OVER` or `WINDOW`, as a `WindowDef`: the matcher reads its expressions, and evaluates none. */
  private window(window: Ast): Node {
    if (window.NamedWindow) return { refname: identifier(window.NamedWindow) }
    const spec = window.WindowSpec
    if (!spec) throw new CannotLower('window')
    const tree: Node = {
      partitionClause: ((spec.partition_by ?? []) as Ast[]).map((e) => this.expression(e)),
      orderClause: ((spec.order_by ?? []) as Ast[]).map((o) => this.sortBy(o)),
    }
    if (spec.window_name) tree.refname = identifier(spec.window_name)
    // `n PRECEDING` and `n FOLLOWING`; `UNBOUNDED` has no `n`.
    const [start, end] = [spec.window_frame?.start_bound, spec.window_frame?.end_bound].map(
      (bound: Ast | undefined) => bound?.Preceding ?? bound?.Following,
    )
    if (start) tree.startOffset = this.expression(start)
    if (end) tree.endOffset = this.expression(end)
    return tree
  }

  /** A call of the function `name` with `args`, as a `FuncCall`. */
  private call(name: Ast[], args: Ast[]): Node {
    const [fn, ...more] = objectName(name)
    if (fn === undefined || more.length > 0) throw new CannotLower('function name')
    const star = args.length === 1 && args.every((arg) => arg.Unnamed === 'Wildcard')
    const values = star
      ? []
      : args.map((arg) => {
          if (!arg.Unnamed?.Expr) throw new CannotLower('function argument')
          return arg.Unnamed.Expr as Ast
        })
    const scalar = (fn === 'max' || fn === 'min') && values.length > 1
    const lowered = values.map((v) => this.expression(v))
    const expression = EXPRESSIONS.get(fn)?.(lowered)
    if (expression) return expression
    const call = callOf(scalar ? `sqlite:${fn}` : (AGGREGATES[fn] ?? fn), lowered)
    if (star) call.FuncCall.agg_star = true
    return call
  }

  /** A call of a function the catalog doesn't know: the matcher can't evaluate it. */
  private unknown(name: string, args: Ast[]): Node {
    return callOf(
      `sqlite:${name.toLowerCase()}`,
      args.map((a) => this.expression(a)),
    )
  }

  private sublink(subLinkType: string, query: Ast, testexpr?: Node): Node {
    // At its opening parenthesis, which the parser doesn't place: the last one before its first keyword.
    const span = firstSpan(query)
    assert(span)
    const location = this.text.lastIndexOf('(', this.offsetOf(span.start))
    const link: Node = { subLinkType, subselect: { SelectStmt: this.query(query) }, location }
    if (testexpr) Object.assign(link, { testexpr, operName: [{ String: { sval: '=' } }] })
    return { SubLink: link }
  }
}

/** Clauses of other dialects a SQLite `SELECT` doesn't have. */
const SELECT_CLAUSES = ['top', 'into', 'prewhere', 'qualify', 'connect_by', 'value_table_mode', 'exclude'].concat([
  'lateral_views',
  'cluster_by',
  'distribute_by',
  'sort_by',
])

const SET_OPERATIONS: Record<string, string> = {
  Union: 'SETOP_UNION',
  Intersect: 'SETOP_INTERSECT',
  Except: 'SETOP_EXCEPT',
}

const JOINS: Record<string, string> = {
  Join: 'JOIN_INNER',
  Inner: 'JOIN_INNER',
  CrossJoin: 'JOIN_INNER',
  Left: 'JOIN_LEFT',
  LeftOuter: 'JOIN_LEFT',
  Right: 'JOIN_RIGHT',
  RightOuter: 'JOIN_RIGHT',
  FullOuter: 'JOIN_FULL',
}

const BOOLEAN_TESTS = { IsTrue: 'IS_TRUE', IsNotTrue: 'IS_NOT_TRUE', IsFalse: 'IS_FALSE', IsNotFalse: 'IS_NOT_FALSE' }

const OPERATORS: Record<string, string> = {
  Eq: '=',
  NotEq: '<>',
  Lt: '<',
  LtEq: '<=',
  Gt: '>',
  GtEq: '>=',
  Plus: '+',
  Minus: '-',
  Multiply: '*',
  Divide: '/',
  Modulo: '%',
  StringConcat: '||',
  Arrow: '->',
  LongArrow: '->>',
}

/** The functions Postgres has expressions of their own for. */
const EXPRESSIONS = new Map<string, (args: Node[]) => Node>([
  ['coalesce', (args) => ({ CoalesceExpr: { args } })],
  ['ifnull', (args) => ({ CoalesceExpr: { args } })],
  // `nullif(a, b)` compares both without a column's affinity.
  [
    'nullif',
    ([a = NULL, b = NULL]) => caseWhen(comparison('AEXPR_OP', '=', withoutAffinity(a), withoutAffinity(b)), NULL, a),
  ],
  ['iif', ([condition, a, b]) => caseWhen(condition, a, b)],
])

/** SQLite's aggregates the lowering calls by the name of the Postgres aggregate meaning the same. */
const AGGREGATES: Record<string, string> = {
  total: 'sum',
  group_concat: 'string_agg',
  json_group_array: 'json_agg',
  jsonb_group_array: 'jsonb_agg',
  json_group_object: 'json_object_agg',
  jsonb_group_object: 'jsonb_object_agg',
}

function callOf(name: string, args: Node[]): Node {
  return { FuncCall: { funcname: [{ String: { sval: name } }], args } }
}

const NULL: Node = { A_Const: { isnull: true } }

function caseWhen(expr: Node | undefined, result: Node | undefined, defresult: Node | undefined): Node {
  return caseOf({ args: [{ CaseWhen: { expr, result } }], defresult })
}

/** A `CaseExpr`, unless one of its conditions has a `COLLATE`: SQLite then compares the result under it too. */
function caseOf(node: Node): Node {
  let collates = false
  walk([node.arg, node.args.map((when: Node) => when.CaseWhen.expr)], (key) => {
    if (key === 'CollateClause') collates = true
  })
  return collates ? callOf('sqlite:case', [node.arg, ...node.args, node.defresult].filter(Boolean)) : { CaseExpr: node }
}

/** `node`'s value alone, compared without the affinity and the collation of a column it names. */
function withoutAffinity(node: Node): Node {
  if (node.RowExpr) return { RowExpr: { args: node.RowExpr.args.map(withoutAffinity) } }
  return node.A_Const || node.ParamRef ? node : callOf('sqlite:value', [node])
}

function not(node: Node): Node {
  return { BoolExpr: { boolop: 'NOT_EXPR', args: [node] } }
}

/** Whether serde wrote a field the statement has: an absent one is `null`, `false` or empty. */
function present(value: unknown): boolean {
  return value !== null && value !== undefined && value !== false && !(Array.isArray(value) && value.length === 0)
}

/** A serde enum value: `"Unit"` or `{ Variant: value }`. */
function variant(node: Ast | string): [string, any] {
  if (typeof node === 'string') return [node, undefined]
  const [entry] = Object.entries(node)
  return entry as [string, any]
}

/** The table an `INSERT`, `UPDATE` or `DELETE` writes, by name; `undefined` when it writes through a join or a
 *  function. */
function writeTarget(statement: Ast): { schemaname?: string; relname: string } | undefined {
  const [kind, write] = variant(statement)
  const single = (tables: Ast[] | undefined) => {
    const [only, ...more] = tables ?? []
    const table = only?.relation?.Table
    return only && more.length === 0 && !only.joins?.length && table && !table.args ? (table.name as Ast[]) : undefined
  }
  let name: Ast[] | undefined
  if (kind === 'Insert') name = write.table?.TableName as Ast[] | undefined
  else if (kind === 'Update') name = single([write.table])
  else if (kind === 'Delete' && !write.tables?.length && !write.using)
    name = single(write.from?.WithFromKeyword ?? write.from?.WithoutKeyword)
  const parts = name && objectName(name)
  if (!parts || parts.length > 2) return undefined
  const [first, second] = parts
  if (second !== undefined) return { schemaname: first, relname: second }
  assert(first !== undefined)
  return { relname: first }
}

/** A name as SQLite matches it: ASCII letters in any case are the same. */
function identifier(ident: Ast | undefined): string {
  if (typeof ident?.value !== 'string') throw new CannotLower('name')
  return foldAscii(ident.value)
}

/** The parts of a dotted name (`main.todos`). */
function objectName(parts: Ast[]): string[] {
  return parts.map((part) => identifier(part.Identifier))
}

/** The last part of a dotted name: `todos` of `main.todos`. */
function lastName(parts: Ast[]): string {
  const name = objectName(parts).at(-1)
  assert(name !== undefined)
  return name
}

function firstIdentifier(parts: Ast[]): Ast {
  const [first] = parts
  assert(first)
  return first.Identifier
}

/** The span of a node's first token: serde writes a node's fields in source order, so it is the first span found. */
function firstSpan(node: unknown): Span | undefined {
  if (Array.isArray(node)) {
    for (const item of node) {
      const span = firstSpan(item)
      if (span) return span
    }
  } else if (node && typeof node === 'object') {
    if ('span' in node && (node as { span: Span }).span.start) return (node as { span: Span }).span
    for (const value of Object.values(node)) {
      const span = firstSpan(value)
      if (span) return span
    }
  }
  return undefined
}
