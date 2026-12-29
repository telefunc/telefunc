export { callFromServer }

import { ShieldValidationError } from '../../../shared/ShieldValidationError.js'
import { addAsyncGeneratorMethods } from '../../../utils/addAsyncGeneratorMethods.js'
import { isAsyncGenerator } from '../../../utils/isAsyncGenerator.js'
import { isPromise } from '../../../utils/isPromise.js'
import { getRawContext, restoreContext, type Context } from '../context/context.js'
import { formatIssues } from './ShieldRefusal.js'
import { validateArguments, type Validated } from './schema/validateArguments.js'
import type { UserShield } from './userShield.js'

/** Calls a telefunction that has a `shield()` as the server's own code does. */
function callFromServer({ handler, schemas }: UserShield, args: unknown[]): unknown {
  const context = getRawContext()
  try {
    const validated = validateArguments(schemas, args)
    if (isPromise(validated)) {
      const pending = callAfterValidation(handler, validated, context)
      return toPendingCall(pending)
    }
    const accepted = getAccepted(validated)
    const result = handler(...accepted)
    if (isAsyncGenerator(result)) return result
    return Promise.resolve(result)
  } catch (err) {
    return toPendingCall(Promise.reject(err))
  }
}

async function callAfterValidation(handler: Function, pending: Promise<Validated<unknown[]>>, context: Context | null) {
  const args = getAccepted(await pending)
  const result = restoreContext(context, () => handler(...args))
  if (isAsyncGenerator(result)) return readInCallerContext(result, context)
  return result
}

// The generator's body runs on each pull, which may come from a different context.
function readInCallerContext(generator: AsyncGenerator<unknown>, context: Context | null): AsyncGenerator<unknown> {
  return {
    [Symbol.asyncIterator]() {
      return this
    },
    next: (sent?: unknown) => restoreContext(context, () => generator.next(sent)),
    throw: (err?: unknown) => restoreContext(context, () => generator.throw(err)),
    return: (value?: unknown) => restoreContext(context, () => generator.return(value)),
    async [Symbol.asyncDispose]() {
      await this.return(undefined)
    },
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
