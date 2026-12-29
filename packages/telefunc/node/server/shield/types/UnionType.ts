export { UnionType }

import type { Check } from './Check.js'
import { Refusal } from './Refusal.js'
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

  read(value: unknown, check: Check): unknown {
    const members = this.getFitting(value)
    const [member] = members
    if (!member) return new Refusal(value, this)
    // The only member says which field it refuses
    if (members.length === 1) return member.read(value, check)
    const best = check.findBest(members, value)
    if (!best) return new Refusal(value, this)
    return check.readOnce(best, value)
  }

  /** The members that `value` looks like */
  getFitting(value: unknown): readonly Type[] {
    return this.inner.filter((member) => member.fits(value))
  }

  getParts(value: unknown): Part[] {
    return this.inner.map((member) => [member, value])
  }
}
