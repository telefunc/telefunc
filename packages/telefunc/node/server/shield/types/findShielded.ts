export { findShielded }

import { Check, type ShieldedValues } from './Check.js'
import { ShieldedType } from './ShieldedType.js'
import type { Part, Type } from './Type.js'
import { UnionType } from './UnionType.js'
import { walk } from './walk.js'

/** Finds the functions, channels, ... in `value`, each with the type of its place. */
function* findShielded(
  type: Type,
  value: unknown,
  shielded: ShieldedValues,
): Generator<[value: unknown, type: ShieldedType]> {
  const check = new Check(shielded)
  const getParts = ([type, value]: Part): readonly Part[] => {
    if (!(type instanceof UnionType)) return type.getParts(value)
    const accepting = check.getAccepting([type], value)
    // Results and arguments checked by a schema may match none of the generated types.
    if (accepting.length === 0) return type.getParts(value)
    return accepting.map((member) => [member, value])
  }
  for (const [found, inner] of walk(type, value, getParts)) {
    if (found instanceof ShieldedType) yield [inner, found]
  }
}
