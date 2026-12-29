export { walk }

import { getOrCreate } from '../../../../utils/getOrCreate.js'
import { isObjectOrFunction } from '../../../../utils/isObjectOrFunction.js'
import type { Check } from './Check.js'
import type { Part, Type } from './Type.js'

/** Each object can appear under several types, or contain itself. Visit each pair once. */
function* walk(type: Type, value: unknown, check?: Check): Generator<Part> {
  const seen = new Map<Type, Set<unknown>>()
  // Not recursive: a page can nest a value deeper than the call stack is.
  const pending: Part[] = [[type, value]]
  for (let part = pending.pop(); part; part = pending.pop()) {
    const [type, value] = part
    const known = getOrCreate(seen, type, () => new Set())
    if (!isObjectOrFunction(value) || known.has(value)) continue
    known.add(value)
    yield part
    for (const inner of type.getParts(value, check)) pending.push(inner)
  }
}
