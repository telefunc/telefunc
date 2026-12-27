export { textOf, builtOf, held, takeHidden, copyResult, copyEnd, isCopyIn, throwIfCancelled }
export type { Known }

import type { Writable } from 'node:stream'
import type { Rows } from '../../../core/vocabulary.js'
import { runFollowUps, settleUnavailable } from '../../../engine/followUps.js'
import { copyRows } from '../../../engine/sharedReads.js'
import { assert } from '../../../util/assert.js'
import type { AppStatement, Failure } from '../../../engine/statement.js'
import { takeHiddenFields, takeHiddenValues } from '../../hiddenColumns.js'
import { closedConnection } from '../errors.js'
import { asText, oursOn } from './ours.js'
import type { Built, PostgresJs, Query, Result } from './postgresJs.js'

/** The app's `query`, from when it ran until it is given to postgres.js by `send()`: the answer comes to us, as `taken`
 *  makes it, and `resolve()` and `reject()` give the app its own. */
function held(query: Query) {
  let [resolve, reject] = [query.resolve.bind(query), query.reject.bind(query)]
  return {
    resolve: (result: Result | Result[]) => resolve(result),
    reject: (err: unknown) => reject(err as Error),
    send<A extends Result | Result[], T>(taken: (answer: A) => T): Promise<T> {
      throwIfCancelled(query)
      const answer = new Promise<T>((resolveTaken, rejectTaken) => {
        const take = (result: A) => resolveTaken(taken(result))
        // On postgres.js 3 and 4.0, a cursor's iterator sets its own for each batch: the last ones get the answer.
        Object.defineProperties(query, {
          resolve: { configurable: true, get: () => take, set: (next: typeof resolve) => (resolve = next) },
          reject: { configurable: true, get: () => rejectTaken, set: (next: typeof reject) => (reject = next) },
        })
      })
      if (query.run) query.run()
      else query.handler(query)
      return answer
    },
  }
}

/** The stream a `copy … from stdin` answers with, which takes its rows. */
function isCopyIn(result: Result | Writable): result is Result & Writable {
  return 'writableFinished' in result
}

/** Tells `statement` how its copy ended: its rows are written once `stream` finishes, and none when the app ends it
 *  before. */
function copyEnd(stream: Writable, statement: AppStatement, rows: ReturnType<typeof oursOn>): Promise<void> {
  return new Promise((ended) => {
    stream.once('finish', () => ended(runFollowUps(statement.succeeded(undefined), rows)))
    stream.once('close', () => {
      if (!stream.writableFinished) settleUnavailable(statement.failed(copyFailure(stream)))
      ended()
    })
  })
}

function copyFailure({ errored }: Writable): Failure {
  if (closedConnection(errored)) return 'unanswered'
  return 'refused'
}

/** postgres.js looks for a cancel once a statement reaches it. */
function throwIfCancelled({ cancelled }: Query): void {
  if (cancelled) throw Object.assign(new Error('canceling statement due to user request'), { code: '57014' })
}

/** The text of a query, the values of its parameters, and the `args` that send them: a value, or one with its type. */
type Known = { text: string; values: unknown[]; args: unknown[] }

/** The text of a query of the client `sql` and its parameters, unless a file has it, it is a batch, or its helpers can't
 *  build it. */
function textOf(query: Query, sql: PostgresJs): Known | undefined {
  const { strings, args, parts } = query
  if (parts || strings.length === 0) return undefined
  if (!query.tagged) {
    const [text] = strings
    assert(text !== undefined)
    return { text, values: args, args }
  }
  if (args.some(isFragment)) return textWithHelpers(query, sql)
  return { text: strings.reduce((text, part, i) => `${text}$${i}${part}`), values: args, args }
}

/** The text postgres.js builds of a template with helpers. */
function textWithHelpers(query: Query, sql: PostgresJs): Known | undefined {
  try {
    const built = builtBy(query, sql)
    if (!built) return undefined
    const { text, values, oids } = built
    return { text, values, args: values.map((value, i) => sql.typed(value, oids[i])) }
  } catch {
    // It fails the same way once sent, which rejects the query.
    return undefined
  }
}

function builtBy(query: Query, sql: PostgresJs): Built | undefined {
  // postgres.js 4.
  if (query.build) return query.build()
  // 3 builds a query on the connection it's sent on, and one nested in the `values` of another with it.
  const { fetch_types: fetchesTypes, shared } = sql.options
  // `sql.array()` needs the types the client's first connection fetches.
  if (fetchesTypes && Object.keys(shared?.typeArrayMap ?? {}).length === 0) return undefined
  const values: unknown[] = []
  const oids: number[] = []
  const inParentheses = sql([query]).build(' values ', values, oids, sql.options)
  return { text: inParentheses.slice(1, -1), values, oids }
}

/** The text sent and its parameters; none when it couldn't be built. A batch's is that of its queries. */
function builtOf(query: Query): { text: string; values: unknown[] } {
  if (query.parts) return { text: query.parts.map((part) => builtOf(part).text).join(';\n'), values: [] }
  if (query.built) return query.built
  // On postgres.js 4, reading `parameters` builds it.
  if (query.string === undefined) return { text: '', values: [] }
  return { text: query.string, values: query.parameters ?? [] }
}

/** `sql(identifier)`, `sql(rows)`, a nested `sql`…``: part of the text rather than a value. */
function isFragment(value: unknown): boolean {
  let first = value
  if (Array.isArray(value)) first = value[0]
  return typeof first === 'object' && first !== null && 'then' in first && !('type' in first)
}

function takeHidden(query: Query, result: Result, statement: AppStatement): Rows {
  if (statement.hiddenColumns === 0 || !Array.isArray(result)) return []
  // The columns array is the prepared statement's own: the next run parses rows by it.
  const columns = [...(result.columns ?? [])]
  const hidden = takeHiddenFields(columns, statement)
  result.columns = columns
  const values = takeHiddenValues(result, hidden, Boolean(query.isRaw))
  if (!statement.returnsRows) result.length = 0
  return asText(values)
}

/** A copy of a result for a read that joined this one: postgres.js's own array, with its `count`, `columns`, …;
 *  `undefined` when its rows can't be copied. */
function copyResult(result: Result): Result | undefined {
  const rows = copyRows(result)
  if (!rows) return undefined
  const copy = new (result.constructor as new () => Result)()
  for (const row of rows) copy.push(row)
  for (const key of ['count', 'state', 'command', 'columns', 'statement'])
    Reflect.set(copy, key, Reflect.get(result, key))
  return copy
}
