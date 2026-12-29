export { shield }

import pc from '@brillout/picocolors'
import { assertUsage } from '../../utils/assert.js'
import { isCallable } from '../../utils/isCallable.js'
import { builtin } from './shield/builtin.js'
import { callFromServer } from './shield/callFromServer.js'
import { assertSchema, isStandardSchema } from './shield/schema/assertSchema.js'
import type { InferInputs, InferOutput, InferOutputs, ShieldArg } from './shield/schema/StandardSchema.js'
import { validateArguments } from './shield/schema/validateArguments.js'
import { getUserShield, setUserShield } from './shield/userShield.js'

type TelefunctionReturn = PromiseLike<unknown> | AsyncGenerator<unknown, unknown, never>
/** What a shielded telefunction returns: a promise, or the async generator of its `async function*`. */
type ShieldedReturn<Return> = Return extends AsyncGenerator<infer Y, infer R, infer N>
  ? AsyncGenerator<Y, R, N>
  : Promise<Awaited<Return>>

/**
 * Validate the arguments of a telefunction with Standard Schemas (Zod, Valibot, ArkType, ...), or with `shield.type`.
 *
 * The telefunction it returns validates the calls from a client and from the server. With Standard Schemas, the
 * telefunction receives what the schemas parsed.
 *
 * https://telefunc.com/shield
 */
function shield<const ShieldArgs extends readonly [ShieldArg, ...ShieldArg[]], Return extends TelefunctionReturn>(
  ...args: [...shieldArgs: ShieldArgs, handler: (this: void, ...args: InferOutputs<ShieldArgs>) => Return]
): (...args: InferInputs<ShieldArgs>) => ShieldedReturn<Return>
function shield(...args: unknown[]): Function {
  const schemas = args.slice(0, -1)
  const handler = args.at(-1)
  assertUsage(
    isCallable(handler) && !isStandardSchema(handler),
    `[shield()] The last argument should be the telefunction, for example ${pc.code('shield(z.string(), async (name) => {})')}. See https://telefunc.com/shield`,
  )
  assertUsage(
    schemas.length > 0,
    '[shield()] Pass at least one schema before the telefunction; a telefunction without arguments needs no shield(). See https://telefunc.com/shield',
  )
  assertUsage(
    !getUserShield(handler),
    '[shield()] The telefunction already has a shield(): pass all its schemas to one shield(). See https://telefunc.com/shield',
  )
  assertSchemas(schemas)
  const userShield = { handler, validate: (args: unknown[]) => validateArguments(schemas, args) }
  const telefunction = (...args: unknown[]) => callFromServer(userShield, args)
  setUserShield(telefunction, userShield)
  return telefunction
}

shield.type = builtin

namespace shield {
  /** The validated TypeScript type of a schema, a `shield.type.*` validator, or a `{ field: schema }` map. */
  export type infer<T extends ShieldArg> = InferOutput<T>
}

function assertSchemas(schemas: unknown[]): asserts schemas is ShieldArg[] {
  for (const [i, schema] of schemas.entries()) assertSchema(schema, `argument ${i}`)
}
