export { UnionType }

import { isObjectOrFunction } from '../../../../utils/isObjectOrFunction.js'
import { getInside } from './getInside.js'
import { CompoundType, type Type } from './Type.js'
import { addLive, REFUSED, type Live, type Reading, type Walk } from './Walk.js'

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
    if (members.length === 1 || !isObjectOrFunction(value)) return member.read(value, walk)
    return walk.once(this, value, () => readAsOneOf(members, value, walk))
  }

  inside(value: object, key: string): readonly Type[] {
    return getInside(this.getMembers(value), value, key)
  }

  /** The members that `value` may be of. All of them if none fits: a function never goes without a check. */
  getMembers(value: unknown): readonly Type[] {
    const members = this.parts.filter((member) => member.fits(value))
    if (members.length === 0) return this.parts
    return members
  }
}

/** Reads `value` as the first member that declares all its fields, else as the first one that accepts it. */
function readAsOneOf(members: readonly Type[], value: unknown, walk: Walk): Reading {
  const accepted: Reading[] = []
  for (const member of members) {
    const reading = walk.try(member, value)
    if (reading.value === REFUSED) continue
    if (reading.dropped === 0 && reading.live.size === 0) return reading
    accepted.push(reading)
  }
  const chosen = accepted.find(({ dropped }) => dropped === 0) ?? accepted[0]
  if (!chosen) return { value: REFUSED, live: new Map(), dropped: 0 }
  // `{ get: () => string } | { get: () => number }`: what `get()` returns can be of both types
  const live: Live = new Map()
  for (const reading of accepted) {
    for (const [value, types] of reading.live) addLive(live, value, types)
  }
  return { ...chosen, live }
}
