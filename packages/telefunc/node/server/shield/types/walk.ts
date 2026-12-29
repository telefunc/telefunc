export { walk }

import { isObjectOrFunction } from '../../../../utils/isObjectOrFunction.js'
import { getOrCreate } from '../../../../utils/getOrCreate.js'
import type { Part, Type } from './Type.js'
import { UnionType } from './UnionType.js'

/** The members of `union` that `value` counts as */
type GetMembers = (union: UnionType, value: unknown) => readonly Type[]

/** All objects and functions inside `value`, with their types. Each only once for each type, as an object can contain
 *  itself. */
function* walk(type: Type, value: unknown, getMembers: GetMembers): Generator<Part> {
  const seen = new Map<Type, Set<unknown>>()
  // Not recursive: a page can nest a value deeper than the call stack is.
  const left: Part[] = [[type, value]]
  for (let part = left.pop(); part; part = left.pop()) {
    const [type, value] = part
    const known = getOrCreate(seen, type, () => new Set())
    if (!isObjectOrFunction(value) || known.has(value)) continue
    known.add(value)
    yield part
    if (type instanceof UnionType) left.push(...getMembers(type, value).map((member): Part => [member, value]))
    else for (const inner of type.getParts(value)) left.push(inner)
  }
}
