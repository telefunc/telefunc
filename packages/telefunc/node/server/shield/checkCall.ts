export { checkCall }

import type { TelefuncId } from '../../../shared/TelefuncId.js'
import { getTelefunctionType, isUnchecked } from './telefunctionTypes.js'
import { findShielded } from './types/findShielded.js'
import type { ShieldedType } from './types/ShieldedType.js'
import { validateArguments } from './schema/validateArguments.js'
import { acceptValidated, userShields } from './userShield.js'
import { ValueShield } from './ValueShield.js'

/** What a page called, and with what */
type Call = {
  telefunction: Function
  args: unknown[]
  telefuncId: TelefuncId
  /** The shields of the functions, channels, ... in `args` */
  shields: ReadonlyMap<unknown, ValueShield>
}

/** The function to run, and what it gets */
type AcceptedCall = { handler: Function; args: unknown[] }

/** Checks a page's call of a telefunction. Throws a `ShieldRefusal` if its arguments are refused. */
async function checkCall({ telefunction, args, telefuncId, shields }: Call): Promise<AcceptedCall> {
  const subject = 'the arguments'
  const type = getTelefunctionType(telefunction)
  if (type && shields.size > 0) addArgumentTypes(shields, type, args)
  const userShield = userShields.get(telefunction)
  if (userShield) {
    const { handler, schemas } = userShield
    const validated = await validateArguments(schemas, args)
    return { handler, args: acceptValidated(validated, { telefuncId, subject, args }) }
  }
  const shield = new ValueShield(telefuncId, isUnchecked(telefunction))
  if (type) shield.addType(type)
  shield.checkArguments({ subject, args, shielded: shields })
  return { handler: telefunction, args }
}

/** From here on, what the page sends to the functions and channels in `args` is checked too. */
function addArgumentTypes(shields: Call['shields'], telefunctionType: ShieldedType, args: unknown[]): void {
  const argsType = telefunctionType.getShield('args')
  if (!argsType) return
  for (const [value, type] of findShielded(argsType, args, shields)) shields.get(value)?.addType(type)
}
