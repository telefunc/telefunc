export type { AppStatement, Failure, FollowUp, Positional, Sql, Statement }

import type { Rows } from '../core/vocabulary.js'
import type { Joined } from './sharedReads.js'

/** How a driver runs one statement: send `text`, give back each row's last `hiddenColumns` values (as text) to
 *  `succeeded` and the rest to the caller (no rows at all unless `returnsRows`), or call `failed`. Run the follow-ups
 *  either returns next, in order, on the same connection, before the caller can send anything else. */
type AppStatement = {
  text: string
  /** On Postgres, when `text` adds to the app's `own`: `unknownName()` is called once it failed because the database
   *  doesn't know a name it added, as a migration outside the app dropped it. The schema is then loaded again before the
   *  next statement; returns whether the app's can be planned and sent once more, as it ran in no transaction. */
  adds?: { own: string; unknownName(): boolean }
  /** The values to send with `text`, when they aren't the caller's. */
  values?: unknown[]
  hiddenColumns: number
  returnsRows: boolean
  /** `hiddenRows`: `undefined` when the driver didn't read them all (a cursor closed before its last rows), or read
   *  them a batch at a time past `PRECISION_BUDGET` (`keepHiddenValues()`): a write then changed what it may have
   *  changed. `command`: the command tag Postgres answered, when the driver tells (a
   *  `COMMIT` that rolled back answers `ROLLBACK`). */
  succeeded(hiddenRows: Rows | undefined, command?: string): FollowUp[]
  failed(how: Failure): FollowUp[]
  /** A query of ours to send on the connection first.
   *  - `reads`: right before `text`, in the same transaction with nothing between: its rows go to `done` before
   *    `succeeded` (a write's rows before it). A driver that doesn't send it makes the write count less precisely.
   *    `positional`: the statement as a driver whose rows come as objects sends it with it (D1's `batch()`), when it
   *    returns rows of its own (`WritePlan.positional`).
   *  - `asks`: the role of the connection of a write or of a live read, or what the role sees, unknown yet: plan the
   *    statement again once it ran, which may then capture its rows, or bound the read by its result. A driver that
   *    doesn't sends it as is. */
  first?:
    | { kind: 'reads'; query: FollowUp; positional?: () => Positional | undefined }
    | { kind: 'asks'; query: FollowUp }
  /** Identical reads: `joined`, one is running: don't send this one, give the caller a copy of that one's result;
   *  `leads`, they wait for this one's: give it to them with `answered()`, `copy` making each its own, or `undefined`
   *  when it can't (they then run their own). */
  sharing?:
    | { kind: 'joined'; joined: Joined }
    | { kind: 'leads'; answered<R>(result: R, copy: (result: R) => R | undefined): void }
  /** What the statement does that a driver runs it by.
   *  - `read`: `keepsSession`, outside a transaction, setting no role, and no query of ours after it: what is planned
   *    after it on its connection may be planned before it ran; `unwatched`, outside `.live()`: sent as written, and
   *    `succeeded()` may come before its rows (as an iterator gives them).
   *  - `loggedWrite`: it may change rows, or the schema (`changesSchema`), on a connection with a change log (SQLite):
   *    the driver has the log made ready before it (`LiveDatabase.readyToWrite()`), and read (`readLog()`) once it ran
   *    or failed, and the session is in the transaction it left the connection in. */
  effect?:
    | { kind: 'read'; keepsSession: boolean; unwatched: boolean }
    | { kind: 'loggedWrite'; changesSchema: boolean; readLog(): void }
  /** Queries of ours naming the tables a transaction changed without the catalog naming them, sent on the same
   *  connection right before it commits, with nothing else between: when one fails, the transaction rolls back and the
   *  caller gets its error. `ownTransaction`: the statement runs in a transaction of ours (`BEGIN`, the statement, the
   *  queries, `COMMIT`); otherwise it is the `COMMIT` they precede. A driver that doesn't send them leaves those
   *  changes counting for every table. */
  beforeCommit?: { queries: FollowUp[]; ownTransaction: boolean }
}

/** How a statement failed: the database `refused` it, or it was `unsent`, its values or its connection wrong.
 *  `unanswered`: no answer came (its connection closed, the app stopped waiting for it), or the driver couldn't read
 *  it; it may have run, and counts as done. */
type Failure = 'refused' | 'unsent' | 'unanswered'

/** The statement as a driver whose rows come as objects sends it with a query read first (D1's `batch()`): each column
 *  the caller gets aliased by its position, `keys`, which rebuild its arrays, then the hidden ones; `names`: a query of
 *  ours reading no rows, which gives those columns' names. */
type Positional = Statement & { keys: string[]; names?: Statement }

/** A query whose rows (each value as text, in an array) go to `done`; `undefined` when it failed. */
type FollowUp = Statement & { done(rows: Rows | undefined): void }

/** A statement to send, with the values of its parameters. */
type Statement = { text: string; values: unknown[] }

/** A statement of the app's as it was called: its text, and the values of its parameters. */
type Sql = { text: string; values: readonly unknown[] }
