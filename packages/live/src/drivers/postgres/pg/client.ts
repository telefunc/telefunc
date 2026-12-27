export { CapturedClient, followUpsOf }

import type { Rows } from '../../../core/vocabulary.js'
import { runFollowUps, sendOrFail, settleUnavailable } from '../../../engine/followUps.js'
import type { LiveDatabase } from '../../../engine/liveDatabase.js'
import type { Reservation, Sharing } from '../../../engine/liveReads.js'
import type { AppStatement, FollowUp } from '../../../engine/statement.js'
import { takeHiddenFields, takeHiddenValues } from '../../hiddenColumns.js'
import { Turns } from '../../turns.js'
import { inOneTransaction, sendWithBeforeCommit } from '../beforeCommit.js'
import { failureOf } from '../errors.js'
import { answered, plannedToSend, sendUpToDate } from '../pgAsync.js'
import { answer } from './answer.js'
import { CapturedCursor } from './cursor.js'
import { observe, type Observer } from './observer.js'
import {
  AS_TEXT,
  isCursor,
  isSubmittable,
  queryConfigOf,
  RESERVATION,
  type PgCallback,
  type PgClient,
  type PgQueryClass,
  type PgQueryConfig,
  type PgResult,
  type Submittable,
} from './pg.js'
import { isShareable, parsedFor, type SharedPgResult } from './sharedResult.js'
import { sendWrite } from './writtenRows.js'

/** The follow-up queries of ours a client still runs, one after the other; settles once they all ended. */
const followingUp = new WeakMap<PgClient, Promise<void>>()

function followUpsOf(client: PgClient): Promise<void> | undefined {
  return followingUp.get(client)
}

/** A client whose statements are all sent through here. */
class CapturedClient {
  private readonly client: PgClient
  /** `pg`'s own `query()`. */
  private readonly send: PgClient['query']
  private readonly live: LiveDatabase
  private readonly rowForm: string | undefined
  private readonly turns = new Turns()

  constructor(client: PgClient, live: LiveDatabase, rowForm: string | undefined) {
    this.client = client
    this.send = client.query.bind(client)
    this.live = live
    this.rowForm = rowForm
  }

  /** What `client.query()` does. */
  query(config: unknown, values?: unknown, callback?: PgCallback) {
    if (isSubmittable(config)) return this.submit(config)
    if (typeof values === 'function') {
      callback = values as PgCallback
      values = undefined
    }
    const { [RESERVATION]: reservation, callback: ownCallback, ...queryConfig } = queryConfigOf(config)
    if (Array.isArray(values)) queryConfig.values = values
    return answer(
      this.turns.take(this.client, (planned) => this.run(queryConfig, reservation, planned)),
      callback ?? ownCallback,
    )
  }

  private async run(
    queryConfig: PgQueryConfig,
    reservation: Reservation | undefined,
    planned: (statement: AppStatement) => void,
  ): Promise<PgResult | PgResult[]> {
    await this.free()
    // Its steps run on this client, in this turn: nothing the caller sends next comes between them.
    const steps = !queryConfig.values?.length && this.live.stepsOn(this.client, queryConfig.text)
    if (steps)
      return inOneTransaction(
        this.live,
        this.client,
        steps,
        (text) => this.run({ ...queryConfig, text }, undefined, () => {}) as Promise<PgResult>,
      )
    // A read reserved before it had a connection is planned once: kept or failed then, not planned again.
    let reserved = reservation
    const { rowForm } = this
    const plan = () => {
      let sharing: Sharing | undefined
      if (rowForm && isShareable(queryConfig)) sharing = { rowForm, reservation: reserved }
      const values = queryConfig.values ?? []
      const statement = this.live.statementFor(this.client, queryConfig.text, values, { sharing })
      reserved = undefined
      return statement
    }
    return sendUpToDate(async (sending) => {
      const toSend = await plannedToSend(plan, this.rowsOf, this.ready)
      if (toSend.kind === 'joined') return parsedFor(toSend.result as SharedPgResult, queryConfig)
      sending(toSend.statement)
      return this.runPlanned(toSend.statement, queryConfig, planned)
    })
  }

  private async runPlanned(
    statement: AppStatement,
    queryConfig: PgQueryConfig,
    planned: (statement: AppStatement) => void,
  ): Promise<PgResult | PgResult[]> {
    const leads = statement.sharing?.kind === 'leads'
    let config = queryConfig
    if (leads) config = { ...queryConfig, rowMode: 'array', types: AS_TEXT }
    const { Query } = this.client.constructor
    if (!statement.returnsRows && Query && !this.client.native)
      return this.runWrite(statement, sent(config, statement), Query)
    const send = () => {
      const sending = this.send(sent(config, statement))
      // Queued on the client: what the caller sends next may be queued after it.
      planned(statement)
      return sending
    }
    const result: PgResult | PgResult[] = await sendOrFail(
      statement,
      () => sendWithBeforeCommit(statement, send, this.rowsOf),
      failureOf,
    )
    // Several statements in one text: nothing was rewritten.
    if (Array.isArray(result)) {
      settleUnavailable(statement.succeeded([]))
      return result
    }
    const hidden = takeHiddenFields(result.fields, statement)
    this.queueFollowUps(
      statement.succeeded(takeHiddenValues(result.rows, hidden, config.rowMode === 'array'), result.command),
    )
    if (!statement.returnsRows) result.rows.length = 0
    if (!leads) return result
    // Text values, parsed by each caller: nothing they parse is shared.
    const shared: SharedPgResult = { result, types: this.client }
    answered(statement, shared, () => shared)
    return parsedFor(shared, queryConfig)
  }

  /** A write that returns no row to the app. */
  private async runWrite(statement: AppStatement, config: PgQueryConfig, Query: PgQueryClass): Promise<PgResult> {
    const send = () => sendWrite(statement, config, Query, this.send)
    const { result, written } = await sendOrFail(statement, send, failureOf)
    result.rows.length = 0
    takeHiddenFields(result.fields, statement)
    this.queueFollowUps(statement.succeeded(written, result.command))
    return result
  }

  /** Loads the schema unless known, through this client. */
  private readonly ready = () => this.live.ready(this.client, this.rowsOf)

  /** Once our follow-up queries ended and the schema is known: what the caller sends next comes after both. */
  private async free(): Promise<void> {
    await followingUp.get(this.client)
    await this.ready()
  }

  /** Sends a query of ours: its rows, as arrays of text. */
  private readonly rowsOf = async (text: string, values: unknown[] = []): Promise<Rows> => {
    const { rows } = (await this.send({ text, values, rowMode: 'array' })) as PgResult
    return rows as Rows
  }

  /** Sent one after the other, after those still running, and before anything the caller sends next (`free()`): the
   *  caller's result doesn't wait for them. */
  private readonly queueFollowUps = (followUps: FollowUp[]): void => {
    if (followUps.length === 0) return
    const { client } = this
    const previous = followingUp.get(client)
    const sendInOrder = async () => {
      await previous
      // One at a time: pg 9 takes no query while two are waiting.
      for (const followUp of followUps) await runFollowUps([followUp], this.rowsOf)
      // None were queued after these: what the caller sends next waits for nothing.
      if (followingUp.get(client) === running) followingUp.delete(client)
    }
    const running = sendInOrder()
    followingUp.set(client, running)
  }

  private submit(submittable: Submittable): Submittable {
    const observer = observe(submittable)
    let send = () => this.sendAsWritten(submittable, observer)
    let settled = observer.done
    if (isCursor(submittable)) {
      // Wrapped now: the caller may read before the statement is planned, and rows only come after.
      const cursor = new CapturedCursor(submittable, observer, this.queueFollowUps)
      send = () => this.sendCursor(submittable, cursor)
      settled = cursor.settled
    }
    void this.turns.take(this.client, () => this.sendInTurn(submittable, send, settled))
    return submittable
  }

  /** Sends `submittable` with `send`; its turn ends once its statement `settled`. */
  private async sendInTurn(submittable: Submittable, send: () => Promise<void>, settled: Promise<void>): Promise<void> {
    try {
      // A `pg-cursor` queues reads until it is submitted.
      await this.free()
      await send()
    } catch (err) {
      return submittable.handleError?.(err as Error)
    }
    await settled
  }

  private async sendCursor(submittable: Submittable, cursor: CapturedCursor): Promise<void> {
    if (cursor.isCancelled) return
    const plan = () => this.live.statementFor(this.client, submittable.text, submittable.values ?? [])
    const toSend = await plannedToSend(plan, this.rowsOf, this.ready)
    // Planned without sharing, it joins no read.
    const { statement } = toSend as Extract<typeof toSend, { kind: 'send' }>
    if (statement.text !== submittable.text) {
      submittable.text = statement.text
      submittable.name = undefined
    }
    if (cursor.begin(statement)) void this.send(submittable)
  }

  /** Sends a submittable that isn't a cursor (an event-based `pg.Query`): its rows reach the caller as events, with
   *  nothing to strip. The client is ready for the next query once it ended, after it failed when it failed. */
  private async sendAsWritten(submittable: Submittable, observer: Observer): Promise<void> {
    const { text, values = [] } = submittable
    const statement = this.live.statementFor(this.client, text, values, { rewrite: false })
    let failed = false
    observer.failed = (err) => {
      failed = true
      settleUnavailable(statement.failed(failureOf(err)))
    }
    observer.ready = () => {
      if (!failed) this.queueFollowUps(statement.succeeded([]))
    }
    void this.send(submittable)
  }
}

function sent(config: PgQueryConfig, statement: AppStatement): PgQueryConfig {
  if (statement.text === config.text) return config
  const rewritten = { ...config, text: statement.text }
  if (!config.name) return rewritten
  // Unnamed: a connection ties a prepared statement's name to one text, and ours changes with what live reads watch. A
  // name also asks for the extended protocol, which binary results need.
  return { ...rewritten, name: undefined, queryMode: 'extended' }
}
