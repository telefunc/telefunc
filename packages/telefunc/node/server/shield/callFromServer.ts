export { callFromServer, getAccepted }

import { ShieldValidationError } from '../../../shared/ShieldValidationError.js'
import { addAsyncGeneratorMethods } from '../../../utils/addAsyncGeneratorMethods.js'
import { isAsyncGenerator } from '../../../utils/isAsyncGenerator.js'
import { isPromise } from '../../../utils/isPromise.js'
import { getRawContext, restoreContext, type Context } from '../context/context.js'
import type { ByHand } from './byHand.js'
import { formatIssues } from './refusal.js'
import type { Validated } from './schema/validateArguments.js'

/** Calls a telefunction that has a `shield()` as the server's own code does. */
function callFromServer({ handler, validate }: ByHand, args: unknown[]): unknown {
  try {
    const validated = validate(args)
    if (isPromise(validated)) return addPendingMethods(callOnceValidated(handler, validated, getRawContext()))
    const result = handler(...getAccepted(validated))
    if (isAsyncGenerator(result)) return result
    return Promise.resolve(result)
  } catch (err) {
    return addPendingMethods(Promise.reject(err))
  }
}

/** Until the validation ends, a call that may give an async generator is a promise with the methods of one. */
function addPendingMethods(result: Promise<unknown>): Promise<unknown> {
  // A caller may only read the result later: its rejection reaches it then, never as an unhandled one
  result.catch(() => {})
  addAsyncGeneratorMethods(result)
  return result
}

/** In the caller's context, which is gone once the validation ended */
async function callOnceValidated(
  handler: Function,
  validated: Promise<Validated<unknown[]>>,
  context: Context | null,
): Promise<unknown> {
  const args = getAccepted(await validated)
  const result = restoreContext(context, () => handler(...args))
  if (isAsyncGenerator(result)) return readInContext(result, context)
  return result
}

/** Each read of a generator runs the telefunction's code. */
function readInContext(generator: AsyncGenerator<unknown>, context: Context | null): AsyncGenerator<unknown> {
  const inContext = <T>(fn: () => T): T => restoreContext(context, fn)
  return {
    [Symbol.asyncIterator]() {
      return this
    },
    next: (sent?: unknown) => inContext(() => generator.next(sent)),
    throw: (err?: unknown) => inContext(() => generator.throw(err)),
    return: (value?: unknown) => inContext(() => generator.return(value)),
    async [Symbol.asyncDispose]() {
      await this.return(undefined)
    },
  }
}

/** Throws what the server's own code gets: it may know why. */
function getAccepted({ value, issues }: Validated<unknown[]>): unknown[] {
  if (issues) throw new ShieldValidationError(formatIssues(issues))
  return value
}
