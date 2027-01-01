export { checkCall, acceptValidated }

import type { TelefuncId } from '../../../shared/TelefuncId.js'
import type { Telefunction } from '../types.js'
import { logRefusal, ShieldRefusal } from './ShieldRefusal.js'
import { schemaIssues, type Validated } from './schema/validateArguments.js'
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

type Sent = { telefuncId: TelefuncId; subject: string; args: unknown[] }

function acceptValidated({ value, issues }: Validated<unknown[]>, { telefuncId, subject, args }: Sent): unknown[] {
  if (!issues) return value
  logRefusal(telefuncId, { subject, value: args, issues })
  throw new ShieldRefusal(schemaIssues(issues))
}
