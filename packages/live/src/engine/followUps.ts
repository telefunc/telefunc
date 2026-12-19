export { runFollowUps, settleUnavailable }

import type { FollowUp } from './liveDatabase.js'

type Rows = (string | null)[][]

/** Runs the queries of ours a statement needs next (`Statement.succeeded()`, `Statement.failed()`) through `rows`, which
 *  gets each at once, in order: a driver that queues them runs them before anything sent after. Each `done` then gets,
 *  in order, its rows as arrays of text, or `undefined` when it failed. */
async function runFollowUps(
  followUps: readonly FollowUp[],
  rows: (text: string, values: unknown[]) => Promise<Rows>,
): Promise<void> {
  const answers = followUps.map(({ text, values }) => sentNow(() => rows(text, values)))
  for (const [i, { done }] of followUps.entries()) done(await answers[i])
}

/** Settles the queries of ours a driver doesn't send: each `done` gets `undefined`, as when it failed, so that what waits
 *  for them goes on: a live read then counts as reading every row of its tables, a write as changing them. */
function settleUnavailable(followUps: readonly FollowUp[]): void {
  for (const { done } of followUps) done(undefined)
}

/** `send()`'s answer, `undefined` when it failed, or threw before sending. */
function sentNow(send: () => Promise<Rows>): Promise<Rows | undefined> {
  try {
    return send().catch(() => undefined)
  } catch {
    return Promise.resolve(undefined)
  }
}
