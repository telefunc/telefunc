export { walk }

import { getOrCreate } from '../../../../utils/getOrCreate.js'
import { isObjectOrFunction } from '../../../../utils/isObjectOrFunction.js'
import type { Part, Type } from './Type.js'

/** Gives `value` and all objects and functions inside it, with their types. `getParts()` decides how it goes on from
 *  each. An object can contain itself, so each comes only once with the same type. */
function* walk(type: Type, value: unknown, getParts: (part: Part) => readonly Part[]): Generator<Part> {
  const seen = new Map<Type, Set<unknown>>()
  // Not recursive: a page can nest a value deeper than the call stack is.
  const left: Part[] = [[type, value]]
  for (let part = left.pop(); part; part = left.pop()) {
    const [type, value] = part
    const known = getOrCreate(seen, type, () => new Set())
    if (!isObjectOrFunction(value) || known.has(value)) continue
    known.add(value)
    yield part
    for (const inner of getParts(part)) left.push(inner)
  }
}
