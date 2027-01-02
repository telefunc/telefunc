export { callReturnedFunction }

import { mapMaybePromise } from '../../../utils/mapMaybePromise.js'
import { assertProtocol } from '../../../wire-protocol/wire/protocolViolation.js'
import { acceptValidated } from './checkCall.js'
import { checkArguments, telefunctionShields } from './telefunction.js'
import type { ValueShield } from './ValueShield.js'

/** A page calls a function that a telefunction returned. */
function callReturnedFunction(fn: Function, args: unknown, shield: ValueShield): unknown {
  assertProtocol(Array.isArray(args), 'the arguments of a returned function')
  const { handler, schemas } = telefunctionShields.get(fn) ?? { handler: fn }
  const subject = `the arguments of ${getLabel(handler)}`
  const type = shield.getType('args')
  const result = checkArguments({ args, schemas, type, isUnchecked: shield.isUnchecked })
  return mapMaybePromise(result, (validated) => {
    const accepted = acceptValidated(validated, { telefuncId: shield.telefuncId, subject, args })
    return handler(...accepted)
  })
}

function getLabel({ name }: Function): string {
  if (name === '') return 'a returned function'
  return `the returned function \`${name}()\``
}
