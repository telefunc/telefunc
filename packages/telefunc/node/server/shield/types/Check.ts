export { Check }
export type { ShieldedValues }

import { getOrCreate } from '../../../../utils/getOrCreate.js'
import { isObject } from '../../../../utils/isObject.js'
import type { Type } from './Type.js'
import { UnionType } from './UnionType.js'

/** The functions, channels, ... that aren't just what the page wrote */
type ShieldedValues = { has(value: unknown): boolean }

/** `accepts()` caches answers for objects so nested unions can share the check of a common member. */
class Check {
  constructor(readonly shielded: ShieldedValues) {}

  /** Whether an object has a field that one of its types doesn't declare. Most values have none. */
  foundUndeclared = false
  private readonly known = new Map<Type, Map<object, boolean>>()

  accepts(type: Type, value: unknown): boolean {
    if (!isObject(value)) return type.check(value, this) === undefined
    const known = getOrCreate(this.known, type, () => new Map<object, boolean>())
    return getOrCreate(known, value, () => {
      try {
        return type.check(value, this) === undefined
      } catch (err) {
        if (err instanceof RangeError) return false
        throw err
      }
    })
  }

  /** Selects union members by shape, checking their contents only when several fit. */
  getAccepting(types: readonly Type[], value: unknown): readonly Type[] {
    const accepting = new Set<Type>()
    for (const type of types) {
      if (type instanceof UnionType) {
        let members = type.getFitting(value)
        if (members.length > 1) members = members.filter((member) => this.accepts(member, value))
        for (const member of this.getAccepting(members, value)) accepting.add(member)
      } else accepting.add(type)
    }
    return [...accepting]
  }
}
