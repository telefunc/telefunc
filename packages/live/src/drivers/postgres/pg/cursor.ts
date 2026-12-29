export { CapturedCursor }

import { createDeferred } from 'telefunc/__internal'
import type { Rows } from '../../../core/vocabulary.js'
import { settleUnavailable } from '../../../engine/followUps.js'
import type { AppStatement, FollowUp } from '../../../engine/statement.js'
import { assert } from '../../../util/assert.js'
import { hiddenNames, keepHiddenValues } from '../../hiddenColumns.js'
import { failedOutdated, failureOf } from '../errors.js'
import type { Observer } from './observer.js'
import type { Cursor, CursorMethods, PgResult } from './pg.js'

/** How many rows of ours a cursor reads at once when the app's statement returns none. */
const HIDDEN_BATCH = 256

/** A cursor whose rows, and the result its reads and events give, reach the caller without the hidden columns. */
class CapturedCursor {
  /** Its statement settled: once the client is ready for the next query after its last rows, its close or its failure;
   *  at once when cancelled. */
  readonly settled: Promise<void>
  /** Closed before it was sent, with nothing to read: it runs nothing. */
  isCancelled = false
  private readonly cursor: Cursor
  /** The methods it came with. */
  private readonly own: CursorMethods
  private readonly queueFollowUps: (followUps: FollowUp[]) => void
  private readonly end: () => void
  private isSettled = false
  private isSent = false
  /** Its statement, once planned, and the names of the hidden columns. */
  private statement: AppStatement | undefined
  private hidden: string[] = []
  private hiddenRows: Rows | undefined = []
  private visible: (result: PgResult) => PgResult = (result) => result
  /** Postgres runs a write to its end on the first read, and gives its rows a batch at a time: closed before its last
   *  ones, the rows it changed are unknown. */
  private rowsRead: 'none' | 'some' | 'all' = 'none'
  /** The rows Postgres returned: when the app's statement returns none (`readsOurs`), one for each row it wrote. */
  private returned = 0
  /** The reads asked before the statement was planned: asked of `pg` once it tells how many rows each gets at once. */
  private readonly unplanned: (() => void)[] = []
  /** The reads asked whose rows haven't come, and the closes asked after them before the cursor was sent or while they
   *  read a write to its end: one close is sent once their rows came. */
  private reading = 0
  private readonly closesAfterReads: ((err?: Error) => void)[] = []

  constructor(cursor: Cursor, observer: Observer, queueFollowUps: (followUps: FollowUp[]) => void) {
    const { promise, resolve } = createDeferred()
    this.settled = promise
    this.end = resolve
    this.cursor = cursor
    this.queueFollowUps = queueFollowUps
    this.own = {
      read: cursor.read.bind(cursor),
      close: cursor.close.bind(cursor),
      emit: cursor.emit.bind(cursor),
      handleCommandComplete: cursor.handleCommandComplete.bind(cursor),
    }
    cursor.emit = (event, ...args) => this.emit(event, args)
    cursor.handleCommandComplete = (message) => {
      this.rowsRead = 'all'
      this.own.handleCommandComplete(message)
    }
    cursor.read = (count, callback) => {
      if (callback) return this.read(count, callback)
      return new Promise((resolve, reject) => {
        cursor.read(count, (err, rows) => {
          if (err) reject(err)
          else resolve(rows)
        })
      })
    }
    cursor.close = (callback) => {
      if (callback) return this.close(callback)
      return new Promise<void>((resolve, reject) => {
        cursor.close((err) => {
          if (err) reject(err)
          else resolve()
        })
      })
    }
    observer.failed = (err) => this.settle(err)
    observer.ready = () => this.settle()
  }

  /** Gives it its statement; whether to send it: closed while it was planned, it isn't, and changed nothing. */
  begin(statement: AppStatement): boolean {
    this.statement = statement
    this.hidden = hiddenNames(statement)
    this.visible = visibleResult(statement, () => this.returned)
    this.readUnplanned()
    if (this.isCancelled) this.queueFollowUps(statement.succeeded([]))
    else this.isSent = true
    return this.isSent
  }

  private settle(err?: Error): void {
    if (this.isSettled) return
    this.isSettled = true
    this.end()
    // Failed before it was planned: `pg` fails the reads asked.
    this.readUnplanned()
    if (!this.isSent) return
    // Sent once planned.
    assert(this.statement)
    if (err) {
      settleUnavailable(this.statement.failed(failureOf(err)))
      // Its reads have the error by now: only the next statement is right.
      failedOutdated(err, this.statement)
      return
    }
    let written = this.hiddenRows
    if (this.rowsRead === 'some') written = undefined
    this.queueFollowUps(this.statement.succeeded(written))
  }

  /** Each row comes as an event first, before any read gives it: the hidden values are taken there. */
  private emit(event: string | symbol, args: unknown[]): boolean {
    if (event === 'end') return this.own.emit('end', this.resultOf(args[0]))
    if (event !== 'row') return this.own.emit(event, ...args)
    const [row, result] = args
    if (this.rowsRead === 'none') this.rowsRead = 'some'
    this.returned++
    // Past the limit they aren't kept: a cursor reads rows a batch at a time to keep memory low.
    this.hiddenRows = keepHiddenValues([row], this.hidden, Array.isArray(row), this.hiddenRows)
    // The app's statement returns no rows: only ours do.
    assert(this.statement)
    return this.statement.returnsRows && this.own.emit('row', row, this.resultOf(result))
  }

  private resultOf(result: unknown): unknown {
    if (result !== this.cursor._result) return result
    return this.visible(result as PgResult)
  }

  private read(count: number, callback: (err: Error | null, rows: unknown[], result: unknown) => void): void {
    this.reading++
    const delivered = (err: Error | null, rows: unknown[], result: unknown): void => {
      // Its rows are all ours: read on to the write's end, else the app's empty batch would look like the end.
      if (!err && rows.length > 0 && this.rowsRead !== 'all' && this.readsOurs()) {
        this.own.read(HIDDEN_BATCH, delivered)
        return
      }
      this.finishRead()
      if (err) return callback(err, rows, result)
      // A read asked before the statement was planned gets its rows only once it was.
      assert(this.statement)
      let own = rows
      if (!this.statement.returnsRows) own = []
      callback(null, own, this.resultOf(result))
    }
    const readBatch = () => {
      let size = count
      // Rows all ours come a batch of ours at a time, however many the app asked for (`0`: all of them).
      if (this.readsOurs()) size = HIDDEN_BATCH
      this.own.read(size, delivered)
    }
    if (this.statement) readBatch()
    else this.unplanned.push(readBatch)
  }

  /** Whether its rows are all ours: the app's statement returns none. */
  private readsOurs(): boolean {
    return this.statement?.returnsRows === false
  }

  private readUnplanned(): void {
    for (const readBatch of this.unplanned.splice(0)) readBatch()
  }

  private finishRead(): void {
    this.reading--
    if (this.reading > 0 || this.closesAfterReads.length === 0) return
    const closes = this.closesAfterReads.splice(0)
    this.own.close((err) => {
      for (const closed of closes) closed(err)
    })
  }

  private close(callback: (err?: Error) => void): void {
    // Before it was sent, or while a write returning no rows is read to its end, it closes once those reads ended.
    if (this.reading > 0 && (!this.isSent || this.readsOurs())) {
      this.closesAfterReads.push(callback)
      return
    }
    // Never sent, `pg`'s close calls back at once.
    if (!this.isSent) {
      this.isCancelled = true
      this.settle()
    }
    this.own.close(callback)
  }
}

/** The fields of a result without the hidden ones, none when the app's statement returns no rows. */
function visibleFields({ fields }: PgResult, statement: AppStatement): PgResult['fields'] {
  if (!statement.returnsRows) return []
  return fields.slice(0, fields.length - statement.hiddenColumns)
}

/** How a cursor's result reaches its caller: its own when the statement adds no column; else its own properties as
 *  `pg` fills them, copied at each delivery, with one list of fields without the hidden ones, and neither fields nor
 *  rows when the app's statement returns none: its count, once it ended, is then the rows it wrote (`returned`), which
 *  Postgres counts for the last batch only. */
function visibleResult(statement: AppStatement, returned: () => number): (result: PgResult) => PgResult {
  if (statement.hiddenColumns === 0 && statement.returnsRows) return (result) => result
  let visible: PgResult | undefined
  let fields: PgResult['fields'] | undefined
  return (result) => {
    visible ??= Object.create(Object.getPrototypeOf(result)) as PgResult
    fields ??= visibleFields(result, statement)
    const ended = result.rowCount !== null
    return Object.assign(
      visible,
      result,
      { fields },
      !statement.returnsRows && { rows: [], ...(ended && { rowCount: returned() }) },
    )
  }
}
