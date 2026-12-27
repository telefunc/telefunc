export { answerOf, arraysThrough, reading }
export type { Answer }

import type { Rows } from '../../../core/vocabulary.js'
import { assert } from '../../../util/assert.js'
import type { InStatement, ResultSet, Row } from './api.js'
import type { Planned } from './statement.js'

/** How a batch's results are read (`Ran`), sending the queries of ours they need next through `execute`. */
function reading(execute: (statement: InStatement) => Promise<ResultSet>) {
  return { rowsOf, decode: answerOf, rows: arraysThrough(execute) }
}

/** Sends queries of ours through `execute`: their rows, as arrays. */
function arraysThrough(
  execute: (statement: InStatement) => Promise<ResultSet>,
): (text: string, values: unknown[]) => Promise<Rows> {
  return async (text, values) => rowsOf(await execute({ sql: text, args: values }))
}

function rowsOf(result: ResultSet): Rows {
  return result.rows.map((row) => Array.from(row) as (string | null)[])
}

/** What the app gets, and the values of our hidden columns in each row. */
type Answer = { answer: ResultSet; hiddenRows: Rows }

/** The result of `planned` as the app's statement answers it: without our hidden columns, and without rows for a write
 *  that returns none of its own; `info` is `WRITE_INFO`'s answer. */
function answerOf({ statement }: Planned, [result, info]: ResultSet[]): Answer {
  assert(result)
  const { hiddenColumns, returnsRows } = statement
  if (hiddenColumns === 0 && returnsRows) return { answer: result, hiddenRows: [] }
  const kept = result.columns.length - hiddenColumns
  const hiddenRows = result.rows.map((row) => Array.prototype.slice.call(row, kept) as (string | null)[])
  const ResultSetOf = result.constructor as new (...fields: unknown[]) => ResultSet
  if (!returnsRows) {
    const { rowsAffected, lastInsertRowid } = info ? infoOf(info) : result
    return { answer: new ResultSetOf([], [], [], rowsAffected, lastInsertRowid), hiddenRows }
  }
  const answer = new ResultSetOf(
    result.columns.slice(0, kept),
    result.columnTypes.slice(0, kept),
    result.rows.map((row) => rowOf(row, result.columns, kept)),
    result.rowsAffected,
    result.lastInsertRowid,
  )
  return { answer, hiddenRows }
}

function infoOf({ rows: [counts] }: ResultSet): Pick<ResultSet, 'rowsAffected' | 'lastInsertRowid'> {
  assert(counts)
  return { rowsAffected: Number(counts[0]), lastInsertRowid: BigInt(counts[1] as string) }
}

/** `row`'s first `length` values, as libSQL makes a row: by index, and by column name for the first of each name. */
function rowOf(row: Row, columns: string[], length: number): Row {
  const kept = {} as Row
  Object.defineProperty(kept, 'length', { value: length })
  for (let i = 0; i < length; i++) {
    Object.defineProperty(kept, i, { value: row[i] })
    const column = columns[i]
    assert(column !== undefined)
    if (!Object.hasOwn(kept, column))
      Object.defineProperty(kept, column, { value: row[i], enumerable: true, configurable: true, writable: true })
  }
  return kept
}
