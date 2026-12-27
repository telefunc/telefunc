export { captureLibsql }

import { readsFirst, runFollowUps, sendOrFail } from '../../../engine/followUps.js'
import type { LiveDatabase } from '../../../engine/liveDatabase.js'
import type { AppStatement } from '../../../engine/statement.js'
import { assert } from '../../../util/assert.js'
import { Turns } from '../../turns.js'
import { batchCommitted, batched, batchFailed } from '../batch.js'
import { failureOf } from '../errors.js'
import { isRemote, type InStatement, type Libsql, type ResultSet, type Transaction } from './api.js'
import { inStatement, LibsqlConnection, ours, ownOf, sent, type App, type Planned } from './connection.js'
import { throwUnbatched, withAppIndex } from './errors.js'
import { catchUpThrough } from './replica.js'
import { answerOf, arraysThrough, rowsOf } from './results.js'
import { CapturedTransaction } from './transaction.js'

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
  new CapturedClient(client, live).capture()
}

class CapturedClient {
  private readonly client: Libsql
  private readonly live: LiveDatabase
  private readonly remote: boolean
  private readonly connection: LibsqlConnection
  private readonly turns = new Turns()
  /** Its own methods, as libSQL made them. */
  private readonly own: Pick<Libsql, 'execute' | 'batch' | 'migrate' | 'transaction' | 'executeMultiple'>

  constructor(client: Libsql, live: LiveDatabase) {
    this.client = client
    this.live = live
    this.remote = isRemote(client)
    this.own = {
      execute: client.execute.bind(client),
      batch: client.batch.bind(client),
      migrate: client.migrate.bind(client),
      transaction: client.transaction.bind(client),
      executeMultiple: client.executeMultiple.bind(client),
    }
    this.connection = new LibsqlConnection(live, client, { remote: this.remote, execute: this.own.execute })
  }

  capture(): void {
    const { client, connection, own } = this
    if (!this.remote) this.live.readsCopy(catchUpThrough(() => this.inTurn(() => client.sync())))
    client.execute = (statement, args) =>
      this.inTurn((planned) => this.execute(inStatement(statement, args), planned)).catch(throwUnbatched)
    client.batch = (statements, mode) => {
      const apps = statements.map((statement) => inStatement(statement))
      return this.inTurn(() => this.batch(apps, mode))
    }
    client.migrate = (statements) => this.inTurn(() => this.migrate(statements))
    client.transaction = (mode) => this.inTurn(() => this.transaction(mode))
    client.executeMultiple = (text) =>
      connection.runMultiple(text, client.execute, () =>
        this.inTurn(() => connection.runAsWritten(text, () => own.executeMultiple(text))),
      )
  }

  /** Runs `call` once the client's calls before it let it; it passes each statement it planned to `planned`. */
  private inTurn<T>(call: (planned: (statement: AppStatement) => void) => Promise<T>): Promise<T> {
    if (this.remote) return call(() => {})
    return this.turns.take(this.client, call)
  }

  private async execute(app: App, tell: (statement: AppStatement) => void): Promise<ResultSet> {
    await this.connection.ready()
    const planned = this.connection.plan(app)
    tell(planned.statement)
    const { first } = planned.statement
    const readsBefore = first?.kind === 'reads'
    if (!readsBefore && !planned.asksInfo) return await this.connection.run(planned, this.own.execute)
    if (!this.remote || !readsBefore || !first.undoneByFailure) return await this.runInTransaction(planned)
    // One request.
    const [answer] = await this.runBatch([planned], 'write')
    assert(answer)
    return answer
  }

  /** Runs `planned` with the queries of ours for its old rows and its answer in a transaction of ours. */
  private async runInTransaction(planned: Planned): Promise<ResultSet> {
    const { statement } = planned
    const first = readsFirst(statement)
    const run = async () => {
      const tx = await this.own.transaction('write')
      const execute = tx.execute.bind(tx)
      try {
        if (first) await runFollowUps([first], arraysThrough(execute))
        const result = await sent(planned, execute, execute).catch(async (err) => {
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
    }
    const { answer, hiddenRows } = await sendOrFail(statement, run, failureOf)
    await runFollowUps(statement.succeeded(hiddenRows), this.connection.rows)
    return answer
  }

  private async batch(apps: App[], mode: string | undefined): Promise<ResultSet[]> {
    await this.connection.ready()
    return await this.runBatch(
      apps.map((app) => this.connection.plan(app)),
      mode,
    )
  }

  /** A batch is one transaction: told whole once it committed, so that no other statement of the client lands inside
   *  it. */
  private async runBatch(planned: Planned[], mode: string | undefined): Promise<ResultSet[]> {
    const session = this.live.session(this.client)
    const batch = batched(planned, ours, ownOf)
    let results: ResultSet[]
    try {
      results = await this.own.batch(batch.sent, mode)
    } catch (err) {
      batchFailed(session, planned, err)
      throw withAppIndex(err, (sent) => batch.appIndex[sent])
    }
    const { rows } = this.connection
    return await batchCommitted(session, { planned, batch, results, rowsOf, decode: answerOf, rows })
  }

  /** Schema changes, in one transaction. */
  private async migrate(statements: InStatement[]): Promise<ResultSet[]> {
    await this.connection.ready()
    const text = statements.map((statement) => inStatement(statement).sql).join('\n;')
    return await this.connection.runAsWritten(text, () => this.own.migrate(statements))
  }

  /** The app's transaction runs as without us once it began. */
  private async transaction(mode: string | undefined): Promise<Transaction> {
    await this.connection.ready()
    const tx = await this.own.transaction(mode)
    new CapturedTransaction(tx, this.live, this.remote).capture()
    return tx
  }
}
