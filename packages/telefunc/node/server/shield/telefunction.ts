export { telefunctionShields, getTelefunctionType, checkArguments }
export type { Shield, FileTypes }

import { assert } from '../../../utils/assert.js'
import { getGlobalObject } from '../../../utils/getGlobalObject.js'
import { getOrCreate } from '../../../utils/getOrCreate.js'
import { isShieldEnabled } from '../serverConfig.js'
import type { ShieldArg } from './schema/StandardSchema.js'
import { validateArguments, type Validated } from './schema/validateArguments.js'
import type { ShieldedValues } from './types/Check.js'
import { Mismatch } from './types/Mismatch.js'
import { readValue, refuseUndeclared } from './types/readValue.js'
import type { Type } from './types/Type.js'
import { TypeTable, type Ref } from './types/TypeTable.js'

type FileTypes = { json: string; refs: Record<string, Ref> }
type Shield = {
  handler: Function
  schemas?: readonly ShieldArg[]
  file?: FileTypes | false
  ref?: Ref
}

// A dev server may load this module several times. Each copy reads the table with its own type classes.
const { telefunctionShields } = getGlobalObject('shield/telefunction.ts', {
  telefunctionShields: new WeakMap<Function, Shield>(),
})
const tables = new WeakMap<FileTypes, TypeTable>()

function getTelefunctionType({ file, ref }: Shield) {
  if (!file || ref === undefined || !isShieldEnabled()) return undefined
  return getOrCreate(tables, file, () => new TypeTable(file.json)).getShielded(ref)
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
      'Expected none, as the function has neither TypeScript types nor a shield(), see https://telefunc.com/shield'
    return { issues: [{ message }] }
  }
  const value = readValue(type, args, refuseUndeclared, shielded)
  if (value instanceof Mismatch) return { issues: [value.toIssue()] }
  assert(Array.isArray(value))
  return { value }
}
