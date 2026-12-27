export { failureOf }

import type { Failure } from '../../engine/statement.js'

/** How SQLite's own errors, and those of a statement a server or its client refused, start: libSQL gives them as the
 *  error's `code`, D1 in its message. */
const REFUSED = /SQLITE_|SQL_|TRANSACTION_|D1_TYPE_ERROR/

/** How the statement that gave `err`, a libSQL client's or D1's, failed: any other error is the network's, or a
 *  timeout. */
function failureOf(err: unknown): Failure {
  const { code, message } = (err ?? {}) as { code?: unknown; message?: unknown }
  return REFUSED.test(`${code} ${message}`) ? 'refused' : 'unanswered'
}
