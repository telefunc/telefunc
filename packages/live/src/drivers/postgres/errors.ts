export { closedConnection, failureOf, failedOutdated }

import type { AppStatement, Failure } from '../../engine/statement.js'

/** postgres.js's own errors of a statement it didn't send. */
const UNSENT = new Set(['CONNECT_TIMEOUT', 'UNDEFINED_VALUE', 'MAX_PARAMETERS_EXCEEDED'])

/** Postgres's errors about a column, a table, a type, or a function or operator it doesn't know. */
const UNKNOWN_NAME = new Set(['42703', '42P01', '42704', '42883'])

/** Tells `statement`, which gave `err`, when that is about a name it added to the app's text (`AppStatement.adds`):
 *  whether to send the app's statement once more. */
function failedOutdated(err: unknown, { text, adds }: AppStatement): boolean {
  const { code, position } = fieldsOf(err)
  if (!adds || position === undefined || !UNKNOWN_NAME.has(code)) return false
  const { own, unknownName } = adds
  // The name's place in the text, in characters from 1.
  const characters = [...text]
  const upToName = characters.slice(0, Number(position)).join('')
  const fromName = characters.slice(Number(position) - 1).join('')
  if (own.startsWith(upToName) || own.endsWith(fromName)) return false
  return unknownName()
}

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
  if (severity !== undefined && !code.startsWith('57P')) return 'refused'
  return 'unanswered'
}

function fieldsOf(err: unknown): { severity?: unknown; syscall?: unknown; position?: unknown; code: string } {
  if (typeof err !== 'object' || err === null) return { code: '' }
  const { severity, syscall, position, code } = err as Record<string, unknown>
  if (typeof code !== 'string') return { severity, syscall, position, code: '' }
  return { severity, syscall, position, code }
}
