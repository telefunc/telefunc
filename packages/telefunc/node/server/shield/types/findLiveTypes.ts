export { findLiveTypes }

import type { Check } from './Check.js'
import { LiveType } from './LiveType.js'
import type { Part, Type } from './Type.js'
import { UnionType } from './UnionType.js'
import { walk } from './walk.js'

/** Finds the live values in `value`: its functions and channels, each with the type of its place. */
function* findLiveTypes(type: Type, value: unknown, check: Check): Generator<[value: unknown, type: LiveType]> {
  const getParts = ([type, value]: Part): readonly Part[] => {
    if (!(type instanceof UnionType)) return type.getParts(value)
    return getMembers(type, value, check).map((member) => [member, value])
  }
  for (const [found, inner] of walk(type, value, getParts)) if (found instanceof LiveType) yield [inner, found]
}

/** The members of `union` that `value` is of */
function getMembers(union: UnionType, value: unknown, check: Check): readonly Type[] {
  const fitting = union.getFitting(value)
  if (fitting.length === 1) return fitting
  const accepting = fitting.filter((member) => check.accepts(member, value))
  if (accepting.length > 0) return accepting
  // A function never goes without a type
  return union.inner
}
