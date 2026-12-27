export { captureTransaction }

import type { LiveDatabase } from '../../../engine/liveDatabase.js'
import { assert } from '../../../util/assert.js'
import { batched, batchRan, batchStopped } from '../batch.js'
import type { BatchStatement, InStatement, ResultSet, Transaction } from './api.js'
import { isBatchError, withAppIndex } from './errors.js'
import { reading } from './results.js'
import { readyThrough, runOn, sendAsWritten } from './run.js'
import { inStatement, ours, ownOf, planOn, type App } from './statement.js'

/** Captures one `transaction()`, from the `BEGIN` it ran on its connection; `remote`: a server's, which each call is a
 *  request to. */
function captureTransaction(tx: Transaction, live: LiveDatabase, remote: boolean): void {
  const execute = tx.execute.bind(tx)
  const batch = tx.batch.bind(tx)
  /** Through `batch()`, as a server's `execute()` goes, which `tx.batch` below replaces. */
  const executeOne = async (statement: InStatement) => {
    const [result] = await batch([statement])
    assert(result)
    return result
  }
  const executeMultiple = tx.executeMultiple.bind(tx)
  const commit = tx.commit.bind(tx)
  const rollback = tx.rollback.bind(tx)
  const close = tx.close.bind(tx)
  // A statement of the transaction may have changed the schema, which `live` then loads again.
  const ready = readyThrough(live, tx, executeOne)
  const plan = planOn(live, tx, remote)
  const session = live.session(tx)
  session.begin()

  /** Runs `app` on the transaction's connection; `send` sends the app's statement itself. */
  const run = async (app: App, send: (statement: InStatement) => Promise<ResultSet>) => {
    await ready()
    return await runOn(plan(app), send, executeOne)
  }
  const runInTurn = async (statements: BatchStatement[]) => {
    const results: ResultSet[] = []
    for (const [index, statement] of statements.entries()) {
      try {
        results.push(await run(inStatement(statement), executeOne))
      } catch (err) {
        throw withAppIndex(err, () => index)
      }
    }
    return results
  }
  /** Runs `statements` in one request. */
  const runAtOnce = async (statements: BatchStatement[]) => {
    const apps = statements.map((statement) => inStatement(statement))
    await ready()
    const planned = apps.map(plan)
    const sending = batched(planned, ours, ownOf)
    let results: ResultSet[]
    try {
      results = await batch(sending.sent)
    } catch (err) {
      const told = withAppIndex(err, (sent) => sending.appIndex[sent])
      batchStopped(planned, isBatchError(told) ? told.statementIndex : undefined)
      throw told
    }
    return await batchRan({ ...reading(executeOne), planned, batch: sending, results })
  }

  tx.batch = remote ? runAtOnce : runInTurn
  tx.execute = async (statement, args) => {
    const app = inStatement(statement, args)
    if (!remote) return await run(app, execute)
    const [result] = await runAtOnce([app])
    assert(result)
    return result
  }
  tx.executeMultiple = async (text) => {
    await ready()
    const statements = live.split(text, 'independent')
    if (!statements) {
      await sendAsWritten(live.statementFor(tx, text, [], { rewrite: false }), () => executeMultiple(text))
      return
    }
    for (const statement of statements) await tx.execute(statement)
  }
  // A server's transaction closes itself as it commits, before what it changed is told.
  let committing = false
  tx.commit = async () => {
    const statement = live.statementFor(tx, 'COMMIT', [])
    committing = true
    try {
      await sendAsWritten(statement, commit)
    } finally {
      committing = false
      if (tx.closed) session.rollback()
    }
  }
  tx.rollback = async () => {
    try {
      await rollback()
    } finally {
      session.rollback()
    }
  }
  tx.close = () => {
    try {
      close()
    } finally {
      if (!committing) session.rollback()
    }
  }
}
