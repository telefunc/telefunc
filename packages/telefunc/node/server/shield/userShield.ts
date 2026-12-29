export { getUserShield, setUserShield }
export type { UserShield }

import { getGlobalObject } from '../../../utils/getGlobalObject.js'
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
