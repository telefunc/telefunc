export { checkMessage, checkSyncSchema, rejectValidationError, throwValidationError }

import { ShieldValidationError } from '../../../shared/ShieldValidationError.js'
import { assertUsage } from '../../../utils/assert.js'
import { markHandled } from '../../../utils/markHandled.js'
import { isPromise } from '../../../utils/isPromise.js'
import { handleCallbackBug } from '../runTelefunc/validateTelefunctionError.js'
import type { ShieldArg } from './schema/StandardSchema.js'
import type { ValueShield } from './ValueShield.js'
import { ShieldRefusal } from './ShieldRefusal.js'
import { checkSchema } from './checkCall.js'

function checkSyncSchema(schema: ShieldArg, value: unknown, subject: string): unknown {
  const parsed = checkSchema(schema, value, subject)
  if (isPromise(parsed)) {
    void parsed.catch(handleCallbackBug)
    assertUsage(false, `The schema for ${subject} must validate synchronously`)
  }
  return parsed
}

function checkMessage<T>(
  sender: 'page' | 'server',
  types: ValueShield | undefined,
  name: string,
  value: T,
  schema?: ShieldArg,
): T
function checkMessage(
  sender: 'page' | 'server',
  types: ValueShield | undefined,
  name: string,
  value: unknown,
  schema?: ShieldArg,
): unknown {
  try {
    if (schema) value = checkSyncSchema(schema, value, 'a message')
    if (types) return types.check(name, value)
    return value
  } catch (error) {
    throwValidationError(sender, error)
  }
}

// Only the page's own mistakes may send it the schema's issues.
function throwValidationError(sender: 'page' | 'server', error: unknown): never {
  if (sender === 'server' && error instanceof ShieldRefusal) {
    throw new ShieldValidationError(error.message, error.issues)
  }
  throw error
}

function rejectValidationError(error: unknown): Promise<never> {
  if (error instanceof ShieldValidationError) return markHandled(Promise.reject(error))
  throw error
}
