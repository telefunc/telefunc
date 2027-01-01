export { runQuery }

import type { Rows } from '../../../core/vocabulary.js'
import { runFollowUps, settleUnavailable } from '../../../engine/followUps.js'
import type { AppStatement } from '../../../engine/statement.js'
import { assert } from '../../../util/assert.js'
import { hiddenNames, keepHiddenValues } from '../../hiddenColumns.js'
import { sendWithBeforeCommit } from '../beforeCommit.js'
import { closedConnection, failedOutdated, failureOf } from '../errors.js'
import { answered, plannedToSend, sendUpToDate } from '../pgAsync.js'
import { batchOf, type Batch } from './batch.js'
import { asText, oursOn, withoutHoles } from './ours.js'
import { handlerOf, type Query, type Reserved, type Result } from './postgresJs.js'
import { builtOf, copyEnd, copyResult, held, isCopyIn, takeHidden, textOf, type Known } from './query.js'
import { runSteps } from './steps.js'
import { rewritten, type Target } from './target.js'

/** Runs `query`, captured, on `target`; `planned` is told each statement it queues on its connection. */
async function runQuery(query: Query, target: Target, planned: (statement: AppStatement) => void = () => {}) {
  await new RunningQuery(query, target, planned).run()
}

class RunningQuery {
  private readonly query: Query
  private readonly target: Target
  private readonly connection: object
  private readonly planned: (statement: AppStatement) => void
  /** What the app awaits. */
  private readonly app: ReturnType<typeof held>
  /** The connection of the pool the statement runs on once it needs one: the one its role is asked on, or the one of
   *  its transaction of ours. It goes back to the pool once our queries after the statement ended, unless it closed:
   *  postgres.js 3 would take it for an open one. */
  private reserved: Reserved | undefined
  /** The values of the rows of a write that returns none to the app, up to `PRECISION_BUDGET` rows. */
  private written: Rows | undefined

  constructor(query: Query, target: Target, planned: (statement: AppStatement) => void) {
    this.query = query
    this.target = target
    this.connection = target.connection ?? {}
    this.planned = planned
    this.app = held(query)
  }

  async run(): Promise<void> {
    const { query, target, connection } = this
    const { live, pool } = target
    // Which connection of a larger pool a statement runs on isn't told: the same one after a transaction or a reserved
    // connection ends, or another one.
    let identity: 'own' | 'any' = 'any'
    if (pool.options.max === 1) identity = 'own'
    live.pooled(connection, pool, identity)
    // As postgres.js does: `.values()` and the like are called before it runs.
    await Promise.resolve()
    try {
      await this.ready()
    } catch (err) {
      return this.app.reject(err)
    }
    const batch = batchOf(query, pool, live)
    if (batch) return this.sendBatch(batch)
    const known = textOf(query, pool)
    const steps = known && query.options.simple && live.stepsOn(connection, known.text)
    if (steps) return runSteps(query, steps, target)
    try {
      if (known) await this.sendKnown(known)
      else await this.sendTextLater()
    } catch (err) {
      this.failed(err)
    } finally {
      this.reserved?.release()
    }
  }

  /** Loads what capturing needs, unless loaded. */
  private readonly ready = () =>
    this.target.live.ready(this.connection, this.ours(), this.target.shared && !this.reserved)

  /** Sends queries of ours on the statement's connection, once it has one of its own. */
  private ours() {
    return oursOn(this.reserved ?? this.target.sql, this.target.pool)
  }

  /** Asks on a connection answering for the statement's: one of a pool whose connections may have different settings
   *  answers for itself only. */
  private readonly ask = async (text: string, values: unknown[]): Promise<Rows> => {
    const { live, shared } = this.target
    if (shared && !live.session(this.connection).answersAsOthers()) await this.reserve()
    return this.ours()(text, values)
  }

  private async reserve(): Promise<void> {
    if (this.reserved) return
    this.reserved = await this.target.sql.reserve()
    this.query.handler = handlerOf(this.reserved)
  }

  private failed(err: unknown): void {
    if (closedConnection(err)) this.reserved = undefined
    this.app.reject(err)
  }

  private async sendKnown(known: Known): Promise<void> {
    // As the app made it: the plan before may have rewritten it, and postgres.js 4 have built its text.
    const { strings, args, tagged, built, forEachFn } = this.query
    const plan = () => {
      Object.assign(this.query, { strings, args, tagged, built, forEachFn })
      return rewritten(this.query, known, { ...this.target, connection: this.connection })
    }
    await sendUpToDate(async (sending) => {
      const toSend = await plannedToSend(plan, this.ask, this.ready)
      if (toSend.kind === 'joined') return this.app.resolve(toSend.result as Result)
      const { statement } = toSend
      sending(statement)
      if (!statement.returnsRows) this.takeEachRow(statement)
      await this.send(statement, () => statement)
    })
  }

  /** Takes each row of a write returning none to the app as it comes: postgres.js holds every row of a result. */
  private takeEachRow(statement: AppStatement): void {
    const { query } = this
    const names = hiddenNames(statement)
    this.written = []
    query.forEachFn = (row: unknown) => {
      this.written = keepHiddenValues([row], names, Boolean(query.isRaw), this.written)
    }
  }

  /** A query `textOf()` doesn't know: its text is known once it was sent. */
  private async sendTextLater(): Promise<void> {
    const later = this.target.live.statementWithTextLater(this.connection)
    await this.send(undefined, () => {
      const { text, values } = builtOf(this.query)
      return later.sent(text, values)
    })
  }

  /** Sends the statement, with our queries before and after it; `sent`: the statement once it was sent. */
  private async send(statement: AppStatement | undefined, sent: () => AppStatement): Promise<void> {
    const { shared } = this.target
    let result: Result
    try {
      if (statement?.beforeCommit?.ownTransaction && shared) await this.reserve()
      const send = () => {
        const answer = this.app.send(withoutHoles)
        // Queued on its connection: what the caller sends next may be queued after it.
        if (statement) this.planned(statement)
        return answer
      }
      result = await sendWithBeforeCommit(statement ?? {}, send, this.ours())
    } catch (err) {
      settleUnavailable(sent().failed(failureOf(err)))
      throw err
    }
    const done = sent()
    if (isCopyIn(result)) {
      const copied = copyEnd(result, done, this.ours())
      this.app.resolve(result)
      if (this.reserved) await copied
      return
    }
    let hidden: Rows | undefined = takeHidden(this.query, result, done)
    if (!done.returnsRows) hidden = this.written && asText(this.written)
    const followUps = runFollowUps(done.succeeded(hidden, result.command), this.ours())
    // A connection someone holds is released once they ended: the caller's may be as soon as it has the result.
    if (!shared) await followUps
    answered(done, result, copyResult)
    this.app.resolve(result)
    if (this.reserved) await followUps
  }

  /** Sends a `sql.batch()` as postgres.js does, in one round trip. */
  private async sendBatch(parts: Batch): Promise<void> {
    const { live, pool, shared } = this.target
    const { connection } = this
    const statements = parts.map(({ part, known }) => rewritten(part, known, { live, pool, connection }))
    let results: Result[] = []
    let hidden: Rows[]
    try {
      hidden = await this.app.send((answer: Result[]) => {
        results = answer
        // At once: its queries' own promises already have the same results.
        return parts.map(({ part }, i) => {
          const [result, statement] = [answer[i], statements[i]]
          assert(result && statement)
          return takeHidden(part, result, statement)
        })
      })
    } catch (err) {
      for (const statement of statements) {
        settleUnavailable(statement.failed(failureOf(err)))
        failedOutdated(err, statement)
      }
      return this.app.reject(err)
    }
    const next = statements.flatMap((statement, i) => statement.succeeded(hidden[i], results[i]?.command))
    const followUps = runFollowUps(next, this.ours())
    if (!shared) await followUps
    this.app.resolve(results)
  }
}
