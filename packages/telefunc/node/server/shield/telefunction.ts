export { telefunctionShields, getShieldedType, checkArguments }
export type { Shield, FileTypes }

import { getGlobalObject } from '../../../utils/getGlobalObject.js'
import { getOrCreate } from '../../../utils/getOrCreate.js'
import { isShieldEnabled } from '../serverConfig.js'
import type { ShieldArg } from './schema/StandardSchema.js'
import type { Telefunction } from '../types.js'
import { validateArguments, type Validated } from './schema/validateArguments.js'
import type { ShieldedValues } from './types/Check.js'
import { Mismatch } from './types/Mismatch.js'
import { readValue } from './types/readValue.js'
import type { Type } from './types/Type.js'
import { TypeTable, type Ref } from './types/TypeTable.js'

type FileTypes = { json: string; refs: Record<string, Ref> }
type Generated = {
  types?: FileTypes | false
  ref?: Ref
}

type Shield = Generated & {
  handler: Telefunction
  schemas?: readonly ShieldArg[]
}

// A dev server may load this module several times. Each copy reads the table with its own type classes.
const { telefunctionShields } = getGlobalObject('shield/telefunction.ts', {
  telefunctionShields: new WeakMap<Function, Shield>(),
})
const tables = new WeakMap<FileTypes, TypeTable>()

function getShieldedType({ types, ref }: Generated) {
  if (!types || ref === undefined || !isShieldEnabled()) return undefined
  return getOrCreate(tables, types, () => new TypeTable(types.json)).getShielded(ref)
}

type Arguments = {
  args: unknown[]
  schemas?: readonly ShieldArg[]
  type?: Type
  isUnchecked: boolean
  shielded?: ShieldedValues
}

type Result = Validated<unknown[]>

function checkArguments({ args, schemas, type, isUnchecked, shielded }: Arguments): Result | Promise<Result> {
  if (schemas) return validateArguments(schemas, args)
  if (!type) {
    if (args.length === 0 || isUnchecked || !isShieldEnabled()) return { value: args }
    const message =
      'Expected none because Telefunc found no generated check or shield(). ' +
      'Define the arguments with shield(), see https://telefunc.com/shield'
    return { issues: [{ message }] }
  }
  const value = readValue(type, args, shielded)
  if (value instanceof Mismatch) return { issues: [value.toIssue()] }
  return { value }
}
