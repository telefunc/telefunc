export { ShieldValidationError, isShieldValidationError }
export type { ShieldIssue }

import { markErrorClass } from './markErrorClass.js'

type ShieldIssue = { argument: number; path: (string | number)[]; message: string }

class ShieldValidationError extends Error {
  /** The issues reported by schemas passed to `shield()`, empty for other refusals. */
  readonly issues: ShieldIssue[]

  constructor(message: string, issues: ShieldIssue[] = []) {
    super(message)
    Object.setPrototypeOf(this, new.target.prototype)
    this.name = 'ShieldValidationError'
    this.issues = issues
    Error.captureStackTrace?.(this, ShieldValidationError)
  }
}

markErrorClass(ShieldValidationError, 'ShieldValidationError')

function isShieldValidationError(thing: unknown): thing is ShieldValidationError {
  return thing instanceof ShieldValidationError
}
