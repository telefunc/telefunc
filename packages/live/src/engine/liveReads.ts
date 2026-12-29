export { LiveReads }
export type { Sharing, Reservation }

import { PRECISION_BUDGET, type Rows } from '../core/vocabulary.js'
import { operandValues, type OperandValue } from '../match/operands.js'
import type { ReadShape } from '../match/readShape.js'
import { keyOfValues } from '../util/keyOfValues.js'
import type { ConnectionSession } from './connection.js'
import type { Decision } from './decide.js'
import type { Engine } from './engine.js'
import type { Hosts } from './hosts.js'
import type { LiveQuery } from './liveQuery.js'
import { READS_EVERYTHING, type ReadPlan, type UnknownWritePlan } from './plan.js'
import { applyPlan } from './planEffects.js'
import { AS_SENT, type Recorder } from './recorder.js'
import type { Schema } from './schema.js'
import { WatchedRead, type Joined, type SharedReads } from './sharedReads.js'
import type { AppStatement, FollowUp, Sql } from './statement.js'

/** How a driver that can hand its result to identical reads (`AppStatement.sharing`) returns rows: reads share only
 *  with reads whose rows come in the same form. */
type Sharing = { rowForm: string; reservation?: Reservation }

/** A read about to run, or that leads identical ones before its driver got a connection (`LiveReads.reserve()`),
 *  planned in the schema's `generation`. */
type Reservation = {
  read: WatchedRead
  lead: ReturnType<SharedReads['lead']> | undefined
  generation: number
  /** It won't run, or failed: nobody watches it, and those that joined it run their own. */
  failed(): void
}

/** The rows of the queries of ours a read needs (`LiveReads.resolve()`), of those it sent. */
type Answers = { state?: Promise<Rows | undefined>; operands?: Promise<Rows | undefined> }

const MAX_KNOWN_OPERANDS = 10_000
/** The savepoint the queries of ours a read needs run in, inside a transaction on Postgres. */
const PROBE = '__telefunc_live_probe'

/** How reads are sent: those of a `.live()` query are watched from before they run, and bounded by their results. */
class LiveReads {
  private readonly engine: Engine
  private readonly schema: Schema
  private readonly hosts: Hosts
  private readonly recorder: Recorder
  /** The values the database gave a read's operands (`operandsKey()`): an identical read doesn't ask again. */
  private readonly knownOperands = new Map<string, readonly OperandValue[]>()

  constructor(engine: Engine, schema: Schema, hosts: Hosts, recorder: Recorder) {
    this.engine = engine
    this.schema = schema
    this.hosts = hosts
    this.recorder = recorder
  }

  /** A read outside `.live()`, sent as written. */
  unwatched(session: ConnectionSession, text: string, plan: ReadPlan): AppStatement {
    const effect = { kind: 'read', keepsSession: keepsSession(plan, session), unwatched: true } as const
    return { ...this.recorder.sent(session, text, { done: () => applyPlan(plan, session) }), effect }
  }

  /** For a driver that gets a connection after the call: `sql` joins an identical read running, or reserves its place
   *  so that those arriving while it waits for a connection join it. */
  reserve(
    plan: ReadPlan,
    sql: Sql,
    live: LiveQuery,
    rowForm: string,
  ): { kind: 'joined'; joined: Joined } | { kind: 'reserved'; reservation: Reservation } | undefined {
    if (!plan.shareable) return undefined
    const key = this.shareKey(sql, undefined, rowForm)
    if (key === undefined) return undefined
    const joined = this.hosts.current().shared.join(key, live)
    if (joined) return { kind: 'joined', joined }
    return { kind: 'reserved', reservation: this.started(plan.shape, sql, live, { key, session: undefined }) }
  }

  /** `sql`, sent with the hidden columns that bound it by its result, unless it joins an identical read running. */
  read(
    session: ConnectionSession,
    { plan, asksRole }: Decision & { kind: 'read' },
    sql: Sql,
    { live, sharing }: { live: LiveQuery; sharing: Sharing | undefined },
  ): AppStatement {
    const reserved = sharing?.reservation
    // Planned again once its role was asked, it shares nothing until then: the reads that joined a read reserved before
    // it had a connection run their own.
    if (asksRole) reserved?.failed()
    const shares = sharing && !asksRole && !reserved && plan.shareable
    let key: string | undefined
    if (shares) key = this.shareKey(sql, session, sharing.rowForm)
    const joined = key !== undefined && this.hosts.current().shared.join(key, live)
    const keeps = keepsSession(plan, session)
    if (joined)
      return {
        ...this.recorder.sent(session, sql.text, {}),
        sharing: { kind: 'joined', joined },
        effect: { kind: 'read', keepsSession: keeps, unwatched: false },
      }
    const running =
      (reserved && !asksRole && this.kept(reserved, session)) || this.started(plan.shape, sql, live, { key, session })
    const { read, lead } = running
    const { liveText, liveValues } = plan
    let asked: FollowUp | undefined
    if (asksRole) asked = this.schema.roleQuery(session)
    // The read planned again once it answered replaces this one.
    const replaced = (rows: Rows | undefined) => {
      running.failed()
      asked?.done(rows)
    }
    return {
      text: liveText ?? sql.text,
      ...(liveText && liveValues && { values: liveValues.map((i) => sql.values[i]) }),
      hiddenColumns: hiddenColumnsOf(plan),
      returnsRows: true,
      succeeded: (hiddenRows) => {
        applyPlan(plan, session)
        return this.resolve(running, rowsKept(plan, hiddenRows), sql, session)
      },
      failed: (how) => {
        running.failed()
        this.recorder.readFailed(session, how)
        return []
      },
      ...(lead && { sharing: { kind: 'leads', answered: (result, copy) => lead.answered(result, copy) } }),
      ...(asked && { first: { kind: 'asks', query: { ...asked, done: replaced } } }),
      effect: { kind: 'read', keepsSession: keeps && !followsUp(read), unwatched: false },
    }
  }

  /** A statement of a `.live()` query the parser can't read: watched as reading every table, so that any committed
   *  write refetches it. It isn't announced as a write as well: its own change would refetch it, again and again. */
  readOfAnything(session: ConnectionSession, text: string, plan: UnknownWritePlan, live: LiveQuery): AppStatement {
    const read = this.anyRead(live, session)
    return {
      text,
      ...AS_SENT,
      succeeded: () => {
        applyPlan(plan, session)
        session.readMade(() => read.read.undone())
        read.resolve(undefined)
        return []
      },
      failed: (how) => {
        read.drop()
        this.recorder.readFailed(session, how)
        return []
      },
    }
  }

  /** A read of every table, of `live`, on `session`: any write from now on changes it. */
  anyRead(live: LiveQuery, session: ConnectionSession): WatchedRead {
    return this.started(READS_EVERYTHING, { text: '', values: [] }, live, { key: undefined, session }).read
  }

  /** A read `live` watches from now on, before it runs. Those with its `key`, if any, join it; `session`: of the
   *  connection it runs on, once known. */
  private started(
    shape: ReadShape,
    sql: Sql,
    live: LiveQuery,
    { key, session }: { key: string | undefined; session: ConnectionSession | undefined },
  ): Reservation {
    const { router, shared } = this.hosts.current()
    const read = new WatchedRead(shape, sql.values, this.operandsOf(shape, sql, session), {
      router,
      listen: this.hosts.listenerOf(shape),
    })
    read.watch(live)
    const snapshot = session?.snapshot()
    if (snapshot) read.sees(snapshot)
    let lead: Reservation['lead']
    if (key !== undefined) lead = shared.lead(key, read, session)
    let settled = false
    const failed = () => {
      if (settled) return
      settled = true
      read.drop()
      lead?.failed()
    }
    return { read, lead, generation: this.schema.generation, failed }
  }

  /** A read reserved before it had a connection, planned for a session as sessions start, once it runs on `session`:
   *  failed, and the reads that joined it run their own, on a connection answering otherwise, or once the schema
   *  changed. */
  private kept(reservation: Reservation, session: ConnectionSession): Reservation | undefined {
    if (session.answersAsOthers() && reservation.generation === this.schema.generation) return reservation
    reservation.failed()
    return undefined
  }

  /** Gives a read its result once the queries of ours it needs answered: the state of its tally, and its operands'
   *  values unless known. Returns those queries, for the driver to run. */
  private resolve(
    { read: watched, generation }: Reservation,
    rows: Rows | undefined,
    sql: Sql,
    session: ConnectionSession,
  ): FollowUp[] {
    const { shape } = watched.read
    // Before the queries of ours it may wait for.
    watched.read.rowsAt = performance.now()
    session.readMade(() => watched.read.undone())
    const followUps: FollowUp[] = []
    const ask = (query: { text: string; params: number[] }) =>
      new Promise<Rows | undefined>((done) =>
        followUps.push({ text: query.text, values: query.params.map((i) => sql.values[i]), done }),
      )
    const { state, operandQuery } = shape
    const answers: Answers = {}
    if (rows && state && !(state.onlyWhenEmpty && rows.length > 0)) answers.state = ask(state)
    if (operandQuery && watched.read.operands === undefined) answers.operands = ask(operandQuery)
    if (followUps.length === 0) {
      watched.resolve(rows)
      return []
    }
    // Unless the schema changed since it was planned: an identical read may then mean other values.
    let key: string | undefined
    if (generation === this.schema.generation) key = this.operandsKey(shape, sql, session)
    void this.resolveWhenAnswered(watched, rows, answers, key)
    // Inside a transaction on Postgres, a query of ours failing would fail the caller's: they run in a savepoint of
    // ours, rolled back after them, which they leave as it was, failed or not.
    if (!session.isOpen() || !this.engine.failureAbortsTransaction) return followUps
    const ours = (text: string): FollowUp => ({ text, values: [], done() {} })
    return [
      ours(`SAVEPOINT ${PROBE}`),
      ...followUps,
      ours(`ROLLBACK TO SAVEPOINT ${PROBE}`),
      ours(`RELEASE SAVEPOINT ${PROBE}`),
    ]
  }

  private async resolveWhenAnswered(
    watched: WatchedRead,
    rows: Rows | undefined,
    answers: Answers,
    operandsKey: string | undefined,
  ): Promise<void> {
    const [state, operandAnswer] = await Promise.all([answers.state, answers.operands])
    const operandRow = operandAnswer?.[0]
    // Not answered, or not as asked: they stay unknown, and any change to the tables counts.
    const operands = operandRow && operandValues(watched.read.shape.operands, operandRow)
    if (operands && operandsKey) {
      if (this.knownOperands.size >= MAX_KNOWN_OPERANDS) this.knownOperands.clear()
      this.knownOperands.set(operandsKey, operands)
    }
    watched.resolve(rows, state, operands)
  }

  /** The values of a read's operands, when it has none to ask the database for, or an identical read did. */
  private operandsOf(
    shape: ReadShape,
    sql: Sql,
    session: ConnectionSession | undefined,
  ): readonly OperandValue[] | undefined {
    if (!shape.operandQuery) return []
    const key = this.operandsKey(shape, sql, session)
    if (key === undefined) return undefined
    return this.knownOperands.get(key)
  }

  /** What makes two reads' operands the same values; `undefined` when they may not be: the connection's settings may
   *  differ from how sessions start (`session`, once known), or a `LIKE` pattern's value may differ on another
   *  connection. */
  private operandsKey(shape: ReadShape, sql: Sql, session: ConnectionSession | undefined): string | undefined {
    if ((session && !session.answersAsOthers()) || shape.operandQuery?.perConnection) return undefined
    return this.keyOf(sql)
  }

  /** What makes two live reads return the same rows (`SharedReads`); `undefined` when they may not: in a transaction,
   *  or on a connection whose settings may differ from how sessions start (`session`, once known). */
  private shareKey(sql: Sql, session: ConnectionSession | undefined, rowForm: string): string | undefined {
    if (session && (session.isOpen() || !session.answersAsOthers())) return undefined
    const key = this.keyOf(sql)
    if (key === undefined) return undefined
    return `${rowForm}\0${key}`
  }

  /** The same for identical statements of one schema; `undefined` when a value has no key. */
  private keyOf({ text, values }: Sql): string | undefined {
    const valuesKey = keyOfValues(values)
    if (valuesKey === undefined) return undefined
    return `${this.schema.generation}\0${valuesKey}\0${text}`
  }
}

/** As `AppStatement.effect` tells, but for the queries of ours after it. */
function keepsSession(plan: ReadPlan, session: ConnectionSession): boolean {
  return !plan.role && !session.isOpen()
}

/** Whether queries of ours run on a read's connection after it (`LiveReads.resolve()`), as of its session: a
 *  `SET TIME ZONE` sent before them would change what they mean. */
function followsUp({ read }: WatchedRead): boolean {
  const { state, operandQuery } = read.shape
  return state !== undefined || (operandQuery !== undefined && read.operands === undefined)
}

/** How many hidden columns `plan`'s rows carry: none when it's sent as written. */
function hiddenColumnsOf({ liveText, shape }: ReadPlan): number {
  if (!liveText) return 0
  return shape.hiddenColumns.length
}

/** The hidden columns' `rows`, as far as a read keeps them: unknown when it's sent as written, or past the budget. */
function rowsKept({ liveText }: ReadPlan, rows: Rows | undefined): Rows | undefined {
  if (!liveText || !rows || rows.length > PRECISION_BUDGET) return undefined
  return rows
}
