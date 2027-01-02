export { ShieldRefusal, logRefusal, formatIssues }

import { STATUS_BODY_SHIELD_VALIDATION_ERROR } from '../../../shared/constants.js'
import { markErrorClass } from '../../../shared/markErrorClass.js'
import { type ShieldIssue, ShieldValidationError } from '../../../shared/ShieldValidationError.js'
import { formatTelefuncId, type TelefuncId } from '../../../shared/TelefuncId.js'
import { hasProp } from '../../../utils/hasProp.js'
import { isProduction } from '../../../utils/isProduction.js'
import { getServerConfig } from '../serverConfig.js'
import type { StandardSchemaV1 } from './schema/StandardSchema.js'
import { type Issue, pathKey } from './schema/validateArguments.js'

/** Only issues from an explicit schema reach the caller. */
class ShieldRefusal extends ShieldValidationError {
  constructor(issues?: ShieldIssue[]) {
    super(`${STATUS_BODY_SHIELD_VALIDATION_ERROR} — see server logs`, issues)
  }
}

markErrorClass(ShieldRefusal, 'ShieldRefusal')

type Refused = {
  /** What was refused: `the arguments` */
  subject: string
  value: unknown
  issues: readonly Issue[]
}

function logRefusal(telefuncId: TelefuncId | undefined, { subject, value, issues }: Refused): void {
  if (!isLogged()) return
  let source = 'Telefunc'
  if (telefuncId) source = formatTelefuncId(telefuncId)
  const detail = formatIssues(issues)
  const parts = [`${STATUS_BODY_SHIELD_VALIDATION_ERROR}: ${source} refused ${subject}: ${detail}.`]
  // It can hold secrets, such as a password
  if (!isProduction()) parts.push(`Received: \`${formatValue(value)}\`.`)
  console.error(parts.join(' '))
}

function isLogged(): boolean {
  const { shieldErrors } = getServerConfig().log
  if (isProduction()) return shieldErrors.prod
  return shieldErrors.dev
}

function formatIssues(issues: readonly Issue[]): string {
  return issues.map(formatIssue).join('; ')
}

/** `0.todo.title: Expected ...` */
function formatIssue({ argument, message, path = [] }: Issue): string {
  const keys = path.map(loggedKey)
  if (argument !== undefined) keys.unshift(String(argument))
  if (keys.length === 0) return message
  return `${keys.join('.')}: ${message}`
}

function loggedKey(segment: PropertyKey | StandardSchemaV1.PathSegment): string {
  if (hasProp(segment, 'logged', 'string')) return segment.logged
  return String(pathKey(segment))
}

function formatValue(value: unknown): string {
  try {
    return JSON.stringify(value, (_key, field) => {
      if (typeof field === 'bigint') return `${field}n`
      return field
    })
  } catch {
    // Nested too deeply
    return '[unserializable]'
  }
}
