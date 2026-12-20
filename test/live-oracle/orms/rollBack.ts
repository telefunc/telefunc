export { ROLL_BACK, rolledBack, refusedNotNull, failsNotNull, ranAnyway }

/** What a transaction the oracle rolls back on purpose throws, once its writes ran. */
const ROLL_BACK = new Error('rolled back on purpose')

const NOT_NULL = /NOT NULL constraint failed/

/** For a transaction rolled back on purpose: rethrows `err` unless it is what rolled it back, `isRollback` (`ROLL_BACK`
 *  by default), found along its causes (an ORM may wrap it). A statement failing before it, or the transaction's
 *  setup failing, fails the write. */
function rolledBack(err: unknown, isRollback: (err: unknown) => boolean = (e) => e === ROLL_BACK): void {
  for (let e = err; e; e = (e as { cause?: unknown }).cause) if (isRollback(e)) return
  throw err
}

/** For a statement written to break a `NOT NULL` constraint: rethrows `err` unless SQLite refused it for that, along
 *  its causes. */
function refusedNotNull(err: unknown): void {
  for (let e = err as { cause?: unknown } | undefined; e; e = e.cause as typeof e) if (NOT_NULL.test(String(e))) return
  throw err
}

/** Runs a statement written to break a `NOT NULL` constraint, which throws at once: it must fail for that. */
function failsNotNull(run: () => unknown): void {
  try {
    run()
  } catch (err) {
    refusedNotNull(err)
    return
  }
  ranAnyway()
}

/** For a statement written to break a `NOT NULL` constraint that ran. */
function ranAnyway(): never {
  throw new Error('A statement written to break a NOT NULL constraint ran')
}
