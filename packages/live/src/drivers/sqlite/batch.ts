export { batched, batchFailed, batchCommitted, batchRan, batchStopped }
export type { Batch }

import type { Rows } from '../../core/vocabulary.js'
import type { ConnectionSession } from '../../engine/connection.js'
import { readsFirst, runFollowUps, settleUnavailable } from '../../engine/followUps.js'
import { assert } from '../../util/assert.js'
import type { AppStatement, FollowUp } from '../../engine/statement.js'
import { failureOf } from './errors.js'

/** The app's statements of a native batch (D1's and libSQL's `batch()`, one transaction), as sent: `sent`, each
 *  statement's query of ours right before it, and `appIndex`, the index of the app's statement each sent one is for. */
type Batch<S> = { sent: S[]; appIndex: number[] }

/** `planned`'s statements as a batch sends them: before each, the query of ours it reads first (`first`), then what
 *  `own` sends for it. */
function batched<P extends { statement: AppStatement }, S>(
  planned: readonly P[],
  first: (query: FollowUp) => S,
  own: (each: P) => S[],
): Batch<S> {
  const sent: S[] = []
  const appIndex: number[] = []
  for (const [index, each] of planned.entries()) {
    const query = readsFirst(each.statement)
    const parts = query ? [first(query), ...own(each)] : own(each)
    for (const part of parts) {
      sent.push(part)
      appIndex.push(index)
    }
  }
  return { sent, appIndex }
}

/** The batch failed with `err`: it rolled back whole, unless no answer came. */
function batchFailed(session: ConnectionSession, planned: readonly { statement: AppStatement }[], err: unknown): void {
  const failure = failureOf(err)
  session.begin()
  for (const { statement } of planned) settleUnavailable(statement.failed(failure))
  if (failure === 'unanswered') session.commit()
  else session.rollback()
}

/** A batch in a transaction of the app's stopped with `err` at its statement `failed` (its first when unknown): the
 *  ones before it ran, whose rows its error took along. */
function batchStopped(planned: readonly { statement: AppStatement }[], err: unknown, failed = 0): void {
  for (const [index, { statement }] of planned.entries()) {
    if (index < failed) settleUnavailable(statement.succeeded(undefined))
    else settleUnavailable(statement.failed(failureOf(err)))
  }
}

/** A batch that ran: its results in the order it sent them (`batch.appIndex`), and how to read them: `rowsOf` those of
 *  a query of ours, `decode` an app's statement's (without the query of ours). `rows` runs the queries of ours they need
 *  next. */
type Ran<P, R, A> = {
  planned: readonly P[]
  batch: Batch<unknown>
  results: R[]
  rowsOf: (result: R) => Rows
  decode: (planned: P, own: R[]) => { answer: A; hiddenRows: Rows }
  rows: (text: string, values: unknown[]) => Promise<Rows>
}

/** The batch committed: tells each statement its rows, together. */
async function batchCommitted<P extends { statement: AppStatement }, R, A>(
  session: ConnectionSession,
  ran: Ran<P, R, A>,
): Promise<A[]> {
  session.begin()
  const { answers, followUps } = tellRows(ran)
  session.commit()
  await runFollowUps(followUps, ran.rows)
  return answers
}

/** The batch ran in a transaction of the app's: tells each statement its rows. */
async function batchRan<P extends { statement: AppStatement }, R, A>(ran: Ran<P, R, A>): Promise<A[]> {
  const { answers, followUps } = tellRows(ran)
  await runFollowUps(followUps, ran.rows)
  return answers
}

function tellRows<P extends { statement: AppStatement }, R, A>({
  planned,
  batch,
  results,
  rowsOf,
  decode,
}: Ran<P, R, A>) {
  const answers: A[] = []
  const followUps: FollowUp[] = []
  let at = 0
  for (const [index, each] of planned.entries()) {
    const { statement } = each
    const own: R[] = []
    while (batch.appIndex[at] === index) {
      const result = results[at++]
      assert(result !== undefined)
      own.push(result)
    }
    const first = readsFirst(statement)
    let firstRows: Rows | undefined
    if (first) {
      const result = own.shift()
      assert(result !== undefined)
      firstRows = rowsOf(result)
    }
    const { answer, hiddenRows } = decode(each, own)
    first?.done(firstRows)
    answers.push(answer)
    followUps.push(...statement.succeeded(hiddenRows))
  }
  return { answers, followUps }
}
