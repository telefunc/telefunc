export { captureLibsql }

import { readsFirst, runFollowUps, sendOrFail, settleUnavailable } from '../../../engine/followUps.js'
import type { LiveDatabase } from '../../../engine/liveDatabase.js'
import { assert } from '../../../util/assert.js'
import type { AppStatement } from '../../../engine/statement.js'
import { Turns } from '../../turns.js'
import { batchCommitted, batched, batchFailed } from '../batch.js'
import { isRemote, type BatchStatement, type InStatement, type Libsql, type ResultSet } from './api.js'
import { throwUnbatched, withAppIndex } from './errors.js'
import { catchUpThrough } from './replica.js'
import { arraysThrough, reading } from './results.js'
import { readyThrough, runOn, sendAsWritten, sent } from './run.js'
import { inStatement, ours, ownOf, planOn, type App, type Planned } from './statement.js'
import { captureTransaction } from './transaction.js'

/**
 * Captures a libSQL client (`@libsql/client`), on a `file:` URL or a server's. It runs each statement on any connection
 * of its pool, so a connection's own change log can't follow them: a write gives its rows through a `RETURNING` of ours,
 * as on D1, and a query of ours reads its old rows first, in one transaction with it. The client is the connection of
 * statements sent alone and of a `batch()`, which is one transaction; each `transaction()` is one of its own.
 *
 * On a file, the client runs each call at once, on one connection: two never overlap. A write of ours holds its
 * transaction across the queries around it, in which another call's write would find the database locked
 * (`SQLITE_BUSY`): the client's calls take turns, a read letting the next start once it's planned. A server runs each
 * call on a connection of its own: they overlap, and a write goes in one request with the query of ours before it.
 *
 * A file may be an embedded replica of a server's database: writes go to the server, reads to the file.
 */
function captureLibsql(client: Libsql, live: LiveDatabase): void {
  const remote = isRemote(client)
  const execute = client.execute.bind(client)
  const batch = client.batch.bind(client)
  const migrate = client.migrate.bind(client)
  const transaction = client.transaction.bind(client)
  const executeMultiple = client.executeMultiple.bind(client)
  const ready = readyThrough(live, client, execute)
  const plan = planOn(live, client, remote)
  const session = live.session(client)
  const turns = new Turns()

  type Call<T> = (taken: (statement: AppStatement) => void) => Promise<T>
  const inTurn = <T>(call: Call<T>): Promise<T> => {
    if (remote) return call(() => {})
    return turns.take(client, call)
  }
  if (!remote) live.readsCopy(catchUpThrough(() => turns.take(client, () => client.sync())))

  client.execute = (statement, args) =>
    inTurn((taken) => executeInTurn(inStatement(statement, args), taken)).catch(throwUnbatched)
  const executeInTurn = async (app: App, taken: (statement: AppStatement) => void) => {
    await ready()
    const planned = plan(app)
    taken(planned.statement)
    const { first } = planned.statement
    const readsBefore = first?.kind === 'reads'
    if (!readsBefore && !planned.asksInfo) return await runOn(planned, execute, execute)
    if (remote && readsBefore && first.undoneByFailure) return await runInBatch(planned)
    return await runInTransaction(planned)
  }
  /** Runs `planned` with the query of ours it reads first as one batch: one request. */
  const runInBatch = async (planned: Planned) => {
    const [answer] = await runBatch([planned], 'write')
    assert(answer)
    return answer
  }
  /** Runs `planned` with the queries of ours for its old rows and its answer in a transaction of ours. */
  const runInTransaction = async (planned: Planned) => {
    const { statement } = planned
    const first = readsFirst(statement)
    const result = await sendOrFail(statement, async () => {
      const tx = await transaction('write')
      const txExecute = tx.execute.bind(tx)
      try {
        if (first) await runFollowUps([first], arraysThrough(txExecute))
        const result = await sent(planned, txExecute).catch(async (err) => {
          // What SQLite kept of a statement that failed (`OR FAIL`) commits, as without a transaction of ours; one
          // that rolled the transaction back (`OR ROLLBACK`) left nothing to commit.
          await tx.commit().catch(() => {})
          throw err
        })
        await tx.commit()
        return result
      } finally {
        tx.close()
      }
    })
    await runFollowUps(statement.succeeded(result.hiddenRows), arraysThrough(execute))
    return result.answer
  }

  // A batch is one transaction: told whole once it committed, so that no other statement of the client lands inside it.
  client.batch = (statements, mode) => inTurn(() => batchInTurn(statements, mode))
  const batchInTurn = async (statements: BatchStatement[], mode?: string) => {
    const apps = statements.map((statement) => inStatement(statement))
    await ready()
    return await runBatch(apps.map(plan), mode)
  }
  const runBatch = async (planned: Planned[], mode?: string) => {
    const sending = batched(planned, ours, ownOf)
    let results: ResultSet[]
    try {
      results = await batch(sending.sent, mode)
    } catch (err) {
      batchFailed(session, planned)
      throw withAppIndex(err, (sent) => sending.appIndex[sent])
    }
    return await batchCommitted(session, { ...reading(execute), planned, batch: sending, results })
  }

  // Schema changes, as written: their writes count their whole tables.
  client.migrate = (statements) => inTurn(() => migrateInTurn(statements))
  const migrateInTurn = async (statements: InStatement[]) => {
    await ready()
    const planned = statements.map((statement) => {
      const { sql } = inStatement(statement)
      return { statement: live.statementFor(client, sql, [], { rewrite: false }) }
    })
    let results: ResultSet[]
    try {
      results = await migrate(statements)
    } catch (err) {
      batchFailed(session, planned)
      throw err
    }
    session.begin()
    for (const { statement } of planned) settleUnavailable(statement.succeeded([]))
    session.commit()
    return results
  }

  client.executeMultiple = async (text) => {
    await ready()
    const statements = live.split(text, 'independent')
    if (!statements) {
      await inTurn(() =>
        sendAsWritten(live.statementFor(client, text, [], { rewrite: false }), () => executeMultiple(text)),
      )
      return
    }
    for (const statement of statements) await client.execute(statement)
  }

  // The app's transaction runs as without us once it began.
  client.transaction = (mode) =>
    inTurn(async () => {
      await ready()
      const tx = await transaction(mode)
      captureTransaction(tx, live, remote)
      return tx
    })
}
