export { closedConnection, failureOf }

import type { Failure } from '../../engine/statement.js'

/** postgres.js's own errors of a statement it didn't send. */
const UNSENT = new Set(['CONNECT_TIMEOUT', 'UNDEFINED_VALUE', 'MAX_PARAMETERS_EXCEEDED'])

/** Whether a statement failed as its connection closed, which ended the transaction: postgres.js 3 crashes on one sent
 *  after. */
function closedConnection(err: unknown): boolean {
  const { severity, code, syscall } = fieldsOf(err)
  return severity === 'FATAL' || syscall !== undefined || code.startsWith('CONNECTION_')
}

/** How the statement that gave `err` failed. Postgres's own errors have a `severity`; that of a server shutting down
 *  (`57P01` and the like) may come once the statement committed. */
function failureOf(err: unknown): Failure {
  const { severity, code, syscall } = fieldsOf(err)
  if (UNSENT.has(code) || syscall === 'connect') return 'unsent'
  return severity !== undefined && !code.startsWith('57P') ? 'refused' : 'unanswered'
}

function fieldsOf(err: unknown): { severity?: unknown; syscall?: unknown; code: string } {
  if (typeof err !== 'object' || err === null) return { code: '' }
  const { severity, syscall, code } = err as { severity?: unknown; syscall?: unknown; code?: unknown }
  return { severity, syscall, code: typeof code === 'string' ? code : '' }
}
