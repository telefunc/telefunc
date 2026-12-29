export { userShields, acceptValidated }
export type { UserShield }

import type { TelefuncId } from '../../../shared/TelefuncId.js'
import { getGlobalObject } from '../../../utils/getGlobalObject.js'
import { logRefusal, ShieldRefusal } from './ShieldRefusal.js'
import type { ShieldArg } from './schema/StandardSchema.js'
import type { Validated } from './schema/validateArguments.js'

type UserShield = { handler: Function; schemas: readonly ShieldArg[] }

/** Keyed by the wrapper that `shield()` returns. */
const { userShields } = getGlobalObject('shield/userShield.ts', { userShields: new WeakMap<Function, UserShield>() })

/** What the schemas made of the arguments that a page sent. Throws a `ShieldRefusal` if they refused them. */
function acceptValidated({ value, issues }: Validated<unknown[]>, sent: unknown[], telefuncId: TelefuncId): unknown[] {
  if (!issues) return value
  logRefusal(telefuncId, { subject: 'the arguments', value: sent, issues })
  throw new ShieldRefusal()
}
