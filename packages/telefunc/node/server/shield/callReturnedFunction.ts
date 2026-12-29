export { callReturnedFunction }

import { mapMaybePromise } from '../../../utils/mapMaybePromise.js'
import { assertProtocol } from '../../../wire-protocol/wire/protocolViolation.js'
import { acceptValidated, getUserShield } from './userShield.js'
import type { ValueShield } from './ValueShield.js'

/** Runs a page's call of a function that a telefunction returned. Throws a `ShieldRefusal` if its arguments are
 *  refused. */
function callReturnedFunction(fn: Function, args: unknown, shield: ValueShield): unknown {
  assertProtocol(Array.isArray(args), 'the arguments of a returned function')
  const userShield = getUserShield(fn)
  if (!userShield) {
    shield.checkArguments(args)
    return fn(...args)
  }
  const { handler, validate } = userShield
  return mapMaybePromise(validate(args), (validated) => {
    return handler(...acceptValidated(validated, args, shield.telefuncId))
  })
}
