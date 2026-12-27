export { failureOf }

import type { Failure } from '../../../engine/statement.js'

/** What the message of a statement SQLite, or D1's binding, refused holds. */
const REFUSED = /SQLITE_|D1_TYPE_ERROR/

/** How the statement that gave `err` failed: any other error is the network's, or a timeout. */
function failureOf(err: unknown): Failure {
  if (REFUSED.test(String(err))) return 'refused'
  return 'unanswered'
}
