export { findShielded }

import { Check, type ShieldedValues } from './Check.js'
import { ShieldedType } from './ShieldedType.js'
import type { Type } from './Type.js'
import { walk } from './walk.js'

/** Finds the functions, channels, ... in `value`, each with the type of its place. */
function* findShielded(
  type: Type,
  value: unknown,
  shielded: ShieldedValues,
): Generator<[value: unknown, type: ShieldedType]> {
  const check = new Check(shielded)
  for (const [partType, partValue] of walk(type, value, check)) {
    if (partType instanceof ShieldedType) yield [partValue, partType]
  }
}
