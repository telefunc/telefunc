export { batched, batchFailed, batchCommitted }
export type { Batch }

import type { ConnectionSession } from '../engine/connection.js'
import { readsFirst, runFollowUps, settleUnavailable } from '../engine/followUps.js'
import type { FollowUp, AppStatement } from '../engine/liveDatabase.js'

type Rows = (string | null)[][]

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

/** The batch failed: it rolled back whole. */
function batchFailed(session: ConnectionSession, planned: readonly { statement: AppStatement }[]): void {
  session.begin()
  for (const { statement } of planned) settleUnavailable(statement.failed())
  session.rollback()
}

/** The batch committed, its results in the order it sent them (`batch.appIndex`): tells each statement its rows, by
 *  `rowsOf` (a query of ours) and `decode` (the app's statement, from its results without the query of ours), then runs
 *  the queries of ours they need next through `rows`. A result that fails to decode still commits its statement, as
 *  having changed what it may have changed, and the first such error is thrown once all of them were told. */
async function batchCommitted<R, A>(
  session: ConnectionSession,
  {
    planned,
    batch,
    results,
    rowsOf,
    decode,
    rows,
  }: {
    planned: readonly { statement: AppStatement }[]
    batch: Batch<unknown>
    results: R[]
    rowsOf: (result: R) => Rows
    decode: (statement: AppStatement, own: R[]) => { answer: A; hiddenRows: Rows }
    rows: (text: string, values: unknown[]) => Promise<Rows>
  },
): Promise<A[]> {
  const answers: A[] = []
  const followUps: FollowUp[] = []
  let undecoded: { error: unknown } | undefined
  let at = 0
  session.begin()
  for (const [index, { statement }] of planned.entries()) {
    const own: R[] = []
    while (batch.appIndex[at] === index) own.push(results[at++]!)
    try {
      const first = readsFirst(statement)
      if (first) first.done(rowsOf(own.shift()!))
      const { answer, hiddenRows } = decode(statement, own)
      answers.push(answer)
      followUps.push(...statement.succeeded(hiddenRows))
    } catch (error) {
      undecoded ??= { error }
      followUps.push(...statement.succeeded(undefined))
    }
  }
  session.commit()
  await runFollowUps(followUps, rows)
  if (undecoded) throw undecoded.error
  return answers
}
