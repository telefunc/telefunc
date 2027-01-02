export { checkCall, acceptValidated, checkSchema }

import { mapMaybePromise } from '../../../utils/mapMaybePromise.js'
import type { ShieldArg } from './schema/StandardSchema.js'
import type { TelefuncId } from '../../../shared/TelefuncId.js'
import type { Telefunction } from '../types.js'
import { logRefusal, ShieldRefusal } from './ShieldRefusal.js'
import { schemaIssues, validateArguments, type Validated } from './schema/validateArguments.js'
import { checkArguments, getTelefunctionType, telefunctionShields } from './telefunction.js'
import { findShielded } from './types/findShielded.js'
import type { ValueShield } from './ValueShield.js'

type Call = {
  telefunction: Telefunction
  args: unknown[]
  telefuncId: TelefuncId
  /** The functions, channels, ... in `args` */
  shields: ReadonlyMap<unknown, ValueShield>
}

/** A page's call goes straight to the handler once its arguments have been checked. */
async function checkCall({ telefunction, args, telefuncId, shields }: Call) {
  const shield = telefunctionShields.get(telefunction) ?? { handler: telefunction }
  const type = getTelefunctionType(shield)
  const argumentType = type?.getShield('args')
  if (argumentType && shields.size > 0) {
    for (const [value, part] of findShielded(argumentType, args, shields)) shields.get(value)?.addType(part)
  }
  const isUnchecked = shield.types === false
  const validated = await checkArguments({
    args,
    type: argumentType,
    schemas: shield.schemas,
    isUnchecked,
    shielded: shields,
  })
  const telefunctionArgs = acceptValidated(validated, { telefuncId, subject: 'the arguments', args })
  return { handler: shield.handler, telefunctionArgs, resultType: type?.getShield('return'), isUnchecked }
}

/** One value an add-on checks with the same schemas as shield(). */
function checkSchema(schema: ShieldArg, value: unknown, subject: string): unknown {
  const args = [value]
  const validated = validateArguments([schema], args)
  return mapMaybePromise(validated, (result) => acceptValidated(result, { subject, args })[0])
}

type Sent = { telefuncId?: TelefuncId; subject: string; args: unknown[] }

function acceptValidated({ value, issues }: Validated<unknown[]>, { telefuncId, subject, args }: Sent): unknown[] {
  if (!issues) return value
  logRefusal(telefuncId, { subject, value: args, issues })
  throw new ShieldRefusal(schemaIssues(issues))
}
