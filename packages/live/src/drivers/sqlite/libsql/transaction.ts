export { CapturedTransaction }

import type { ConnectionSession } from '../../../engine/connection.js'
import type { LiveDatabase } from '../../../engine/liveDatabase.js'
import { assert } from '../../../util/assert.js'
import { batched, batchRan, batchStopped } from '../batch.js'
import type { InStatement, ResultSet, Transaction } from './api.js'
import { inStatement, LibsqlConnection, ours, ownOf, type App } from './connection.js'
import { isBatchError, withAppIndex } from './errors.js'
import { answerOf, rowsOf } from './results.js'

/** One `transaction()`, from the `BEGIN` it ran on its connection; `remote`: a server's, which each call is a request
 *  to. */
class CapturedTransaction {
  private readonly tx: Transaction
  private readonly live: LiveDatabase
  private readonly remote: boolean
  private readonly session: ConnectionSession
  private readonly connection: LibsqlConnection
  /** Its own methods, as libSQL made them. */
  private readonly own: Pick<Transaction, 'execute' | 'batch' | 'executeMultiple' | 'commit' | 'rollback' | 'close'>
  /** A server's transaction closes itself as it commits, before what it changed is told. */
  private isCommitting = false

  constructor(tx: Transaction, live: LiveDatabase, remote: boolean) {
    this.tx = tx
    this.live = live
    this.remote = remote
    this.session = live.session(tx)
    this.own = {
      execute: tx.execute.bind(tx),
      batch: tx.batch.bind(tx),
      executeMultiple: tx.executeMultiple.bind(tx),
      commit: tx.commit.bind(tx),
      rollback: tx.rollback.bind(tx),
      close: tx.close.bind(tx),
    }
    const execute = (statement: InStatement) => this.executeOne(statement)
    this.connection = new LibsqlConnection(live, tx, { remote, execute })
  }

  capture(): void {
    const { tx, connection, own } = this
    this.session.begin()
    tx.execute = (statement, args) => this.execute(inStatement(statement, args))
    tx.batch = (statements) => {
      const apps = statements.map((statement) => inStatement(statement))
      return this.remote ? this.runAtOnce(apps) : this.runInTurn(apps)
    }
    tx.executeMultiple = (text) =>
      connection.runMultiple(text, tx.execute, () => connection.runAsWritten(text, () => own.executeMultiple(text)))
    tx.commit = () => this.commit()
    tx.rollback = () => this.rollback()
    tx.close = () => this.close()
  }

  private async execute(app: App): Promise<ResultSet> {
    if (!this.remote) return await this.run(app, this.own.execute)
    const [result] = await this.runAtOnce([app])
    assert(result)
    return result
  }

  /** Runs `app` on the transaction's connection; `send` sends the app's statement itself. */
  private async run(app: App, send: (statement: InStatement) => Promise<ResultSet>): Promise<ResultSet> {
    await this.connection.ready()
    return await this.connection.run(this.connection.plan(app), send)
  }

  private async runInTurn(apps: App[]): Promise<ResultSet[]> {
    const results: ResultSet[] = []
    for (const [index, app] of apps.entries()) {
      try {
        results.push(await this.run(app, (statement) => this.executeOne(statement)))
      } catch (err) {
        throw withAppIndex(err, () => index)
      }
    }
    return results
  }

  /** Runs `apps` in one request. */
  private async runAtOnce(apps: App[]): Promise<ResultSet[]> {
    await this.connection.ready()
    const planned = apps.map((app) => this.connection.plan(app))
    const batch = batched(planned, ours, ownOf)
    let results: ResultSet[]
    try {
      results = await this.own.batch(batch.sent)
    } catch (err) {
      const told = withAppIndex(err, (sent) => batch.appIndex[sent])
      batchStopped(planned, err, isBatchError(told) ? told.statementIndex : undefined)
      throw told
    }
    return await batchRan({ planned, batch, results, rowsOf, decode: answerOf, rows: this.connection.rows })
  }

  /** Through `batch()`, as a server's `execute()` goes. */
  private async executeOne(statement: InStatement): Promise<ResultSet> {
    const [result] = await this.own.batch([statement])
    assert(result)
    return result
  }

  private async commit(): Promise<void> {
    this.isCommitting = true
    try {
      await this.connection.runAsWritten('COMMIT', this.own.commit)
    } finally {
      this.isCommitting = false
      if (this.tx.closed) this.session.rollback()
    }
  }

  private async rollback(): Promise<void> {
    try {
      await this.own.rollback()
    } finally {
      this.session.rollback()
    }
  }

  private close(): void {
    try {
      this.own.close()
    } finally {
      if (!this.isCommitting) this.session.rollback()
    }
  }
}
