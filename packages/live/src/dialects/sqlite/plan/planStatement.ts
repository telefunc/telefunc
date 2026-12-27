export { planStatement }

import type { Catalog } from '../../../core/catalog.js'
import type { StatementToken } from '../../../core/dialect.js'
import { assert } from '../../../util/assert.js'
import type { Plan } from '../../../engine/plan.js'
import { planRead } from '../../../engine/planRead.js'
import { SQLITE } from '../dialect.js'
import { Lowering } from '../lower.js'
import { parseSqlite, type Ast } from '../parser.js'
import { CannotLower, identifier, objectName, variant } from '../ast.js'
import { numberParams, tokensOf, nameOf } from '../tokens.js'
import { READING_PRAGMAS, planPragma } from './planPragma.js'
import { planWrite } from './planWrite.js'

/** What a statement the parser can't read may have changed: anything, a table or the schema. */
const ANYTHING: Plan = { kind: 'unknownWrite', tables: 'all', schemaChange: true, unread: true }

/** What a SQLite statement may change, and how to bound a read by its result. */
function planStatement(text: string, catalog: Catalog): Plan {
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
    case 'Analyze':
    case 'Explain':
    case 'ExplainTable':
      return { kind: 'none' }
    case 'Pragma':
      if (!node.value || (!node.is_eq && READING_PRAGMAS.has(objectName(node.name).join('.')))) return { kind: 'none' }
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
function isRead(tokens: StatementToken[]): boolean {
  const words = new Set(tokens.map((token) => token.word))
  const reads = ['select', 'values', 'with'].includes(tokens[0]?.word ?? '')
  return reads && !WRITING_WORDS.some((word) => words.has(word)) && tokens.slice(0, -1).every((t) => t.text !== ';')
}

const WRITING_WORDS = ['insert', 'update', 'delete', 'replace']

/** A read the planner can't follow: any change to a table its text names counts, or to any table when it reads one the
 *  catalog doesn't know. */
function readOfNamed(text: string, catalog: Catalog): Plan {
  const tokens = tokensOf(text)
  const nameAt = (i: number) => nameOf(tokens[i]?.text ?? '')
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
