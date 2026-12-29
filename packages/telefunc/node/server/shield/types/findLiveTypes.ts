export { findLiveTypes }

import { Check, type LiveValues } from './Check.js'
import { LiveType } from './LiveType.js'
import type { Part, Type } from './Type.js'
import { UnionType } from './UnionType.js'
import { walk } from './walk.js'

/** Finds the live values in `value`: its functions and channels, each with the type of its place. */
function* findLiveTypes(type: Type, value: unknown, live: LiveValues): Generator<[value: unknown, type: LiveType]> {
  const check = new Check(live)
  const getParts = ([type, value]: Part): readonly Part[] => {
    const parts = type.getParts(value)
    if (!(type instanceof UnionType)) return parts
    const accepting = check.getAccepting([type], value)
    // A function never goes without a type
    if (accepting.length === 0) return parts
    return accepting.map((member) => [member, value])
  }
  for (const [found, inner] of walk(type, value, getParts)) if (found instanceof LiveType) yield [inner, found]
}
