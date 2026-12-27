export { textOf, builtOf, held, takeHidden, copyResult, copyEnd, isCopyIn, throwIfCancelled }
export type { Known }

import type { Writable } from 'node:stream'
import type { Rows } from '../../../core/vocabulary.js'
import { runFollowUps, settleUnavailable } from '../../../engine/followUps.js'
import { copyRows } from '../../../engine/sharedReads.js'
import { assert } from '../../../util/assert.js'
import type { AppStatement } from '../../../engine/statement.js'
import { takeHiddenFields, takeHiddenValues } from '../../hiddenColumns.js'
import { closedConnection } from '../errors.js'
import { asText, oursOn } from './ours.js'
import type { Query, Result } from './postgresJs.js'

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
      if (!stream.writableFinished)
        settleUnavailable(statement.failed(closedConnection(stream.errored) ? 'unanswered' : 'refused'))
      ended()
    })
  })
}

/** postgres.js looks for a cancel once a statement reaches it. */
function throwIfCancelled({ cancelled }: Query): void {
  if (cancelled) throw Object.assign(new Error('canceling statement due to user request'), { code: '57014' })
}

/** The text of a query, and its parameters. */
type Known = { text: string; args: unknown[] }

/** The text of a query and its parameters, unless a template's helpers build part of it, or a file has it. */
function textOf(query: Query): Known | undefined {
  if (query.strings.length === 0) return undefined
  if (!query.tagged) {
    const [text] = query.strings
    assert(text !== undefined)
    return { text, args: query.args }
  }
  if (query.args.some(isFragment)) return undefined
  return { text: query.strings.reduce((text, part, i) => `${text}$${i}${part}`), args: query.args }
}

/** The text sent and its parameters; none when it couldn't be built. A batch's is that of its queries. */
function builtOf(query: Query): { text: string; values: unknown[] } {
  if (query.parts) return { text: query.parts.map((part) => builtOf(part).text).join(';\n'), values: [] }
  if (query.built) return query.built
  // On postgres.js 4, reading `parameters` builds it.
  return query.string === undefined ? { text: '', values: [] } : { text: query.string, values: query.parameters ?? [] }
}

/** `sql(identifier)`, `sql(rows)`, a nested `sql`…``: part of the text rather than a value. */
function isFragment(value: unknown): boolean {
  const first = Array.isArray(value) ? value[0] : value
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
