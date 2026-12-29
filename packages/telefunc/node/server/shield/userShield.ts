export { getUserShield, setUserShield, acceptValidated }
export type { UserShield }

import type { TelefuncId } from '../../../shared/TelefuncId.js'
import { getGlobalObject } from '../../../utils/getGlobalObject.js'
import { logRefusal, ShieldRefusal } from './ShieldRefusal.js'
import type { Validated } from './schema/validateArguments.js'

/** What the user passed to `shield()`: the telefunction, and the schemas as a function */
type UserShield = {
  handler: Function
  validate: (args: unknown[]) => Validated<unknown[]> | Promise<Validated<unknown[]>>
}

const { userShields } = getGlobalObject('shield/userShield.ts', { userShields: new WeakMap<Function, UserShield>() })

/** `telefunction` is what `shield()` returned. */
function getUserShield(telefunction: Function): UserShield | undefined {
  return userShields.get(telefunction)
}

function setUserShield(telefunction: Function, userShield: UserShield): void {
  userShields.set(telefunction, userShield)
}

/** What the schemas made of the arguments that a page sent. Throws a `ShieldRefusal` if they refused them. */
function acceptValidated({ value, issues }: Validated<unknown[]>, sent: unknown[], telefuncId: TelefuncId): unknown[] {
  if (!issues) return value
  logRefusal(telefuncId, { subject: 'the arguments', value: sent, issues })
  throw new ShieldRefusal()
}
