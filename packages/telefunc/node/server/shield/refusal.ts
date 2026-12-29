export { ShieldRefusal, refuse, formatIssues }

import { STATUS_BODY_SHIELD_VALIDATION_ERROR } from '../../../shared/constants.js'
import { markErrorClass } from '../../../shared/markErrorClass.js'
import { ShieldValidationError } from '../../../shared/ShieldValidationError.js'
import { formatTelefuncId, type TelefuncId } from '../../../shared/TelefuncId.js'
import { isProduction } from '../../../utils/isProduction.js'
import { getServerConfig } from '../serverConfig.js'
import type { StandardSchemaV1 } from './schema/StandardSchema.js'

/** What a page sent isn't of its type. Its message may reach the page, so only the server's log says more. */
class ShieldRefusal extends ShieldValidationError {
  constructor() {
    super(`${STATUS_BODY_SHIELD_VALIDATION_ERROR} — see server logs`)
  }
}

markErrorClass(ShieldRefusal, 'ShieldRefusal')

type Refused = {
  /** What was refused: `the arguments` */
  subject: string
  value: unknown
  issues: readonly StandardSchemaV1.Issue[]
}

/** Logs why, and returns what to throw or to answer. */
function refuse(telefuncId: TelefuncId, { subject, value, issues }: Refused): ShieldRefusal {
  if (isLogged()) {
    const parts = [
      `${STATUS_BODY_SHIELD_VALIDATION_ERROR}: ${formatTelefuncId(telefuncId)} refused ${subject}: ${formatIssues(issues)}.`,
    ]
    // It can hold secrets, such as a password
    if (!isProduction()) parts.push(`Received: \`${formatValue(value)}\`.`)
    console.error(parts.join(' '))
  }
  return new ShieldRefusal()
}

function isLogged(): boolean {
  const { shieldErrors } = getServerConfig().log
  if (isProduction()) return shieldErrors.prod
  return shieldErrors.dev
}

function formatIssues(issues: readonly StandardSchemaV1.Issue[]): string {
  return issues.map(formatIssue).join('; ')
}

/** `0.todo.title: Expected ...` */
function formatIssue({ message, path = [] }: StandardSchemaV1.Issue): string {
  if (path.length === 0) return message
  return `${path.map(formatKey).join('.')}: ${message}`
}

function formatKey(segment: PropertyKey | StandardSchemaV1.PathSegment): string {
  if (typeof segment === 'object') return String(segment.key)
  return String(segment)
}

function formatValue(value: unknown): string {
  try {
    return JSON.stringify(value, (_key, field) => {
      if (typeof field === 'bigint') return `${field}n`
      return field
    })
  } catch {
    // For example an object that contains itself
    return '[unserializable]'
  }
}
