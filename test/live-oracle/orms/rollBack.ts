export { ROLL_BACK, SKIPPED, Unexpected, rolledBack, refusedNotNull, failsNotNull, ranAnyway }

/** What a transaction the oracle rolls back on purpose throws, once its writes ran. */
const ROLL_BACK = new Error('rolled back on purpose')

/** What a write returns when a row it needs is missing (the user to own its todo): it ran nothing. */
const SKIPPED = Symbol('skipped')

/** A write written to fail one way that failed another: its own failure, never the database refusing its data. */
class Unexpected extends Error {}

/** SQLite's refusal of a statement leaving `users.name` empty. */
const NAME_NOT_NULL = /NOT NULL constraint failed: users\.name/

/** For a transaction rolled back on purpose: rethrows `err` unless it is what rolled it back, `isRollback` (`ROLL_BACK`
 *  by default), found along its causes (an ORM may wrap it). A statement failing before it, or the transaction's
 *  setup failing, fails the write. */
function rolledBack(err: unknown, isRollback: (err: unknown) => boolean = (e) => e === ROLL_BACK): void {
  for (let e = err; e; e = (e as { cause?: unknown }).cause) if (isRollback(e)) return
  throw err
}

/** For a statement written to leave `users.name` empty: returns when SQLite refused it for that, along `err`'s causes,
 *  as statement `index` of a batch when the error tells which (libSQL's `statementIndex`); any other failure is
 *  `Unexpected`. */
function refusedNotNull(err: unknown, index?: number): void {
  let refused = false
  let at: number | undefined
  for (let e = err as Cause | undefined; e; e = e.cause) {
    refused ||= NAME_NOT_NULL.test(String(e))
    at ??= e.statementIndex
  }
  if (refused && (index === undefined || at === undefined || at === index)) return
  throw new Unexpected(`A statement written to leave users.name empty failed otherwise: ${String(err)}`)
}

type Cause = { cause?: Cause; statementIndex?: number }

/** Runs a statement written to leave `users.name` empty, which throws at once: it must fail for that. */
function failsNotNull(run: () => unknown): void {
  try {
    run()
  } catch (err) {
    refusedNotNull(err)
    return
  }
  ranAnyway()
}

/** For a statement written to leave `users.name` empty that ran. */
function ranAnyway(): never {
  throw new Error('A statement written to break a NOT NULL constraint ran')
}
