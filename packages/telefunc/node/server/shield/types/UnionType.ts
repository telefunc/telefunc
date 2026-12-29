export { UnionType }

import { isObject } from '../../../../utils/isObject.js'
import { CompoundType, type Type } from './Type.js'
import { REFUSED, type Reading, type Walk } from './Walk.js'

/** Its parts are its members. */
class UnionType extends CompoundType<readonly Type[]> {
  get name(): string {
    const names = this.parts.map((member) => member.name)
    return [...new Set(names)].join(' | ')
  }

  fits(value: unknown): boolean {
    return this.parts.some((member) => member.fits(value))
  }

  read(value: unknown, walk: Walk): unknown {
    const members = this.parts.filter((member) => member.fits(value))
    const [member] = members
    if (!member) return walk.refuse(value, this)
    // Read by itself, the only member names the field that it refuses
    if (members.length === 1 || !isObject(value)) return member.read(value, walk)
    return walk.once(this, value, () => readAsOneOf(members, value, walk))
  }

  /** What all members have inside if none fits: a function never goes without a check. */
  inside(value: object, key: string): readonly Type[] {
    let members = this.parts.filter((member) => member.fits(value))
    if (members.length === 0) members = [...this.parts]
    return members.flatMap((member) => member.inside(value, key))
  }
}

/** Reads `value` as the first member that declares all its fields, else as the first one that accepts it. */
function readAsOneOf(members: readonly Type[], value: unknown, walk: Walk): Reading {
  const accepted: Reading[] = []
  for (const member of members) {
    const reading = walk.try(member, value)
    if (reading.value === REFUSED) continue
    if (reading.dropped === 0) return reading
    accepted.push(reading)
  }
  return accepted[0] ?? { value: REFUSED, live: [], dropped: 0 }
}
