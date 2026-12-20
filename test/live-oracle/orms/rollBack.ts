export { ROLL_BACK, rolledBack, refusedByConstraint }

/** What a transaction the oracle rolls back on purpose throws, once its writes ran. */
const ROLL_BACK = new Error('rolled back on purpose')

const CONSTRAINT = /SQLITE_CONSTRAINT|constraint failed/

/** For a transaction rolled back on purpose: rethrows `err` unless it is what rolled it back, `isRollback` (`ROLL_BACK`
 *  by default), found along its causes (an ORM may wrap it). A statement failing before it, or the transaction's
 *  setup failing, fails the write. */
function rolledBack(err: unknown, isRollback: (err: unknown) => boolean = (e) => e === ROLL_BACK): void {
  for (let e = err; e; e = (e as { cause?: unknown }).cause) if (isRollback(e)) return
  throw err
}

/** For a statement written to break a constraint: rethrows `err` unless SQLite refused it for one, along its causes. */
function refusedByConstraint(err: unknown): void {
  for (let e = err as { code?: unknown; cause?: unknown } | undefined; e; e = e.cause as typeof e)
    if (CONSTRAINT.test(`${e.code} ${e}`)) return
  throw err
}
