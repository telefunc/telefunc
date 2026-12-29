export { callReturnedFunction }

import { mapMaybePromise } from '../../../utils/mapMaybePromise.js'
import { assertProtocol } from '../../../wire-protocol/wire/protocolViolation.js'
import { validateArguments } from './schema/validateArguments.js'
import { acceptValidated, userShields } from './userShield.js'
import type { ValueShield } from './ValueShield.js'

/** Runs a page's call of a function that a telefunction returned. Throws a `ShieldRefusal` if its arguments are
 *  refused. */
function callReturnedFunction(fn: Function, args: unknown, shield: ValueShield): unknown {
  assertProtocol(Array.isArray(args), 'the arguments of a returned function')
  const userShield = userShields.get(fn)
  const subject = `the arguments of ${getLabel(userShield?.handler ?? fn)}`
  if (!userShield) {
    shield.checkArguments({ subject, args })
    return fn(...args)
  }
  const { handler, schemas } = userShield
  const result = validateArguments(schemas, args)
  return mapMaybePromise(result, (validated) => {
    const accepted = acceptValidated(validated, { telefuncId: shield.telefuncId, subject, args })
    return handler(...accepted)
  })
}

function getLabel({ name }: Function): string {
  if (name === '') return 'a returned function'
  return `the returned function \`${name}()\``
}
