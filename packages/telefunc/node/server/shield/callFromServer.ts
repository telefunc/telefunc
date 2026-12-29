export { callFromServer }

import { ShieldValidationError } from '../../../shared/ShieldValidationError.js'
import { addAsyncGeneratorMethods } from '../../../utils/addAsyncGeneratorMethods.js'
import { isAsyncGenerator } from '../../../utils/isAsyncGenerator.js'
import { isPromise } from '../../../utils/isPromise.js'
import { getRawContext, restoreContext } from '../context/context.js'
import { formatIssues } from './ShieldRefusal.js'
import type { Validated } from './schema/validateArguments.js'
import type { UserShield } from './userShield.js'

/** Calls a telefunction that has a `shield()` as the server's own code does. */
function callFromServer({ handler, validate }: UserShield, args: unknown[]): unknown {
  const context = getRawContext()
  const call = (validated: Validated<unknown[]>) => {
    return restoreContext(context, () => handler(...getAccepted(validated)))
  }
  try {
    const validated = validate(args)
    if (isPromise(validated)) return toPendingCall(validated.then(call))
    const result = call(validated)
    if (isAsyncGenerator(result)) return result
    return Promise.resolve(result)
  } catch (err) {
    return toPendingCall(Promise.reject(err))
  }
}

/** The telefunction may be an `async function*`: `for await` works on the promise too. */
function toPendingCall(result: Promise<unknown>): Promise<unknown> {
  addAsyncGeneratorMethods(result)
  return result
}

/** Throws what the server's own code gets: it may know why. */
function getAccepted({ value, issues }: Validated<unknown[]>): unknown[] {
  if (issues) throw new ShieldValidationError(formatIssues(issues))
  return value
}
