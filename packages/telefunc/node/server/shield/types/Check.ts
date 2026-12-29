export { Check }

import { getOrCreate } from '../../../../utils/getOrCreate.js'
import type { Type } from './Type.js'
import { UnionType } from './UnionType.js'

/** What the types say about the parts of one value. A type is asked about a part only once: a union asks each of its
 *  members, so three unions inside each other would ask 2 * 2 * 2 times. */
class Check {
  /** Whether an object has a field that one of its types doesn't declare. Most values have none. */
  foundUndeclared = false
  private readonly known = new Map<Type, Map<unknown, boolean>>()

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

  /** With the members that accept `value` in place of each union */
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
