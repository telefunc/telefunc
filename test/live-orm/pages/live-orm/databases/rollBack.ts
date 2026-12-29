export { ROLL_BACK, rolledBack }

/** What a transaction rolled back on purpose throws, once its insert ran. */
const ROLL_BACK = new Error('Roll back')

/** For a transaction rolled back on purpose: rethrows `err` unless it is what rolled it back, `isRollback` (`ROLL_BACK`
 *  by default), found along its causes (an ORM may wrap it). Its insert failing fails the call. */
function rolledBack(err: unknown, isRollback: (err: unknown) => boolean = (e) => e === ROLL_BACK): void {
  for (let e = err; e; e = (e as { cause?: unknown }).cause) if (isRollback(e)) return
  throw err
}
