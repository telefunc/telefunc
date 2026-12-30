export { wrapTelefunction }

import { ShieldValidationError } from '../../../shared/ShieldValidationError.js'
import { addAsyncGeneratorMethods } from '../../../utils/addAsyncGeneratorMethods.js'
import { isAsyncGenerator } from '../../../utils/isAsyncGenerator.js'
import { isPromise } from '../../../utils/isPromise.js'
import { getRawContext, restoreContext, type Context } from '../context/context.js'
import { formatIssues } from './ShieldRefusal.js'
import type { Validated } from './schema/validateArguments.js'
import { checkArguments, getTelefunctionType, telefunctionShields, type Shield } from './telefunction.js'

// The server passes functions and channels directly, without reviving them from a request.
const fromServer = { has: () => true }

function wrapTelefunction(shield: Shield) {
  // It keeps what else the app put on the function
  const telefunction = new Proxy(shield.handler, { apply: (_handler, _this, args) => callFromServer(shield, args) })
  telefunctionShields.set(telefunction, shield)
  return telefunction
}

/** The server's own call starts in the caller's context. */
function callFromServer(shield: Shield, args: unknown[]) {
  const { handler, schemas } = shield
  let pending: Promise<unknown>
  try {
    const type = getTelefunctionType(shield)?.getShield('args')
    const validated = checkArguments({ args, schemas, type, isUnchecked: shield.types === false, shielded: fromServer })
    if (!isPromise(validated)) {
      const accepted = getAccepted(validated)
      const result = handler(...accepted)
      if (isAsyncGenerator(result)) return result
      return Promise.resolve(result)
    }
    pending = callAfterValidation(handler, validated)
  } catch (err) {
    pending = Promise.reject(err)
  }
  // The telefunction may be an `async function*`: `for await` works on the promise too.
  addAsyncGeneratorMethods(pending)
  return pending
}

async function callAfterValidation(handler: Function, pending: Promise<Validated<unknown[]>>) {
  const context = getRawContext()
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

/** Throws what the server's own code gets: it may know why. */
function getAccepted({ value, issues }: Validated<unknown[]>): unknown[] {
  if (issues) throw new ShieldValidationError(formatIssues(issues))
  return value
}
