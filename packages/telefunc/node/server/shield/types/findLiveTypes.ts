export { findLiveTypes }

import type { Check } from './Check.js'
import { LiveType } from './LiveType.js'
import type { Type } from './Type.js'
import type { UnionType } from './UnionType.js'
import { walk } from './walk.js'

/** Finds the functions and channels in `value`, each with the type of its place. */
function* findLiveTypes(type: Type, value: unknown, check: Check): Generator<[value: unknown, type: LiveType]> {
  const getMembers = (union: UnionType, value: unknown) => {
    const fitting = union.getFitting(value)
    if (fitting.length === 1) return fitting
    const accepting = fitting.filter((member) => check.accepts(member, value))
    if (accepting.length > 0) return accepting
    // A function never goes without a type
    return union.inner
  }
  for (const [inner, found] of walk(type, value, getMembers)) if (inner instanceof LiveType) yield [found, inner]
}
