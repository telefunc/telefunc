export { Check }
export type { LiveValues }

import { getOrCreate } from '../../../../utils/getOrCreate.js'
import type { Type } from './Type.js'
import { UnionType } from './UnionType.js'

type LiveValues = { has(value: unknown): boolean }

/** `accepts()` caches each answer so nested unions can share the check of a common member. */
class Check {
  /** `live` has the functions, channels, ... that aren't just what the page wrote. */
  constructor(private readonly live: LiveValues) {}

  /** Whether an object has a field that one of its types doesn't declare. Most values have none. */
  foundUndeclared = false
  private readonly known = new Map<Type, Map<unknown, boolean>>()

  isLive(value: unknown): boolean {
    return this.live.has(value)
  }

  accepts(type: Type, value: unknown): boolean {
    const known = getOrCreate(this.known, type, () => new Map<unknown, boolean>())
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
        for (const member of this.getAccepting(this.getMembers(type, value), value)) accepting.add(member)
      } else accepting.add(type)
    }
    return [...accepting]
  }

  private getMembers(union: UnionType, value: unknown): readonly Type[] {
    const members = union.getFitting(value)
    if (members.length === 1) return members
    return members.filter((member) => this.accepts(member, value))
  }
}
