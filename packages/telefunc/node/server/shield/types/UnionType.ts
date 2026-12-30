export { UnionType }

import type { Check } from './Check.js'
import { Mismatch } from './Mismatch.js'
import { CompoundType, type Part, type Type } from './Type.js'

/** A value of it is of one of the types in `inner`, its members. */
class UnionType extends CompoundType<readonly Type[]> {
  get name(): string {
    const names = this.inner.map((member) => member.name)
    return [...new Set(names)].join(' | ')
  }

  fits(value: unknown): boolean {
    return this.inner.some((member) => member.fits(value))
  }

  check(value: unknown, check: Check): Mismatch | undefined {
    const fitting = this.getFitting(value)
    // The only member says which field it refuses
    if (fitting.length === 1) return fitting[0]?.check(value, check)
    if (fitting.some((member) => check.accepts(member, value))) return undefined
    return new Mismatch(value, this)
  }

  // When looking for fields to keep from a previous value, consider every member.
  getParts(value: unknown, check?: Check): Part[] {
    let members = this.inner
    if (check) {
      // A server result or a schema input may match none of the generated types.
      const matching = check.getAccepting([this], value)
      if (matching.length > 0) members = matching
    }
    return members.map((member) => [member, value])
  }

  /** The members that `value` looks like */
  getFitting(value: unknown): readonly Type[] {
    return this.inner.filter((member) => member.fits(value))
  }
}
