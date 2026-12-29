export { linkTable }
export type { ShieldTable }

import { assert } from '../../../../utils/assert.js'
import { getOrCreate } from '../../../../utils/getOrCreate.js'
import type { Entry, Ref } from '../../../server/shield/types/TypeTable.js'
import type { FoundType, FoundTypes } from './compiler/TypeReader.js'

type ShieldTable = { entries: Entry[]; telefunctions: Map<string, Ref> }

/** Makes the table that the server reads: only the types that it uses. */
function linkTable({ types, telefunctions }: FoundTypes): ShieldTable {
  const linker = new Linker(types)
  const linked = new Map<string, Ref>()
  for (const [name, ref] of telefunctions) linked.set(name, linker.link(ref))
  return { entries: linker.linkEntries(), telefunctions: linked }
}

class Linker {
  /** Where each type that's used goes in the table */
  private readonly places = new Map<number, number>()
  private readonly leadToLive: Set<number>

  constructor(private readonly types: readonly FoundType[]) {
    this.leadToLive = this.findWaysToLive()
  }

  link(ref: Ref): Ref {
    const target = this.resolve(ref)
    if (typeof target === 'string') return target
    if (!this.isUsed(target)) return 'any'
    return getOrCreate(this.places, target, () => this.places.size)
  }

  linkEntries(): Entry[] {
    const entries: Entry[] = []
    // This loop also goes over the types that it adds
    for (const place of this.places.keys()) {
      entries.push(replaceRefs(this.flatten(this.getEntry(place)), (ref) => this.link(ref)))
    }
    return entries
  }

  /** Where the server doesn't check a value, it still needs to find the functions and channels in it. */
  private isUsed(place: number): boolean {
    return this.types[place]?.position === 'checked' || this.leadToLive.has(place) || this.isTag(place)
  }

  /** Whether it tells the members of a union apart: `{ type: 'text' } | { type: 'number' }` */
  private isTag(ref: Ref): boolean {
    const target = this.resolve(ref)
    if (typeof target === 'string') return target === 'null' || target === 'undefined'
    const entry = this.getEntry(target)
    if (entry[0] === 'union') return getRefs(entry).every((member) => this.isTag(member))
    return entry[0] === 'const' || entry[0] === 'bigint'
  }

  /** `(string | null) | undefined` is one union. */
  private flatten(entry: Entry): Entry {
    if (entry[0] !== 'union') return entry
    return ['union', ...new Set(this.getMembers(entry))]
  }

  private getMembers(union: Entry): Ref[] {
    return getRefs(union).flatMap((member) => {
      const target = this.resolve(member)
      if (typeof target === 'string') return target
      const entry = this.getEntry(target)
      if (entry[0] === 'union') return this.getMembers(entry)
      return target
    })
  }

  /** The functions and channels, and all types that contain one */
  private findWaysToLive(): Set<number> {
    const holders = new Map<Ref, number[]>()
    const found = new Set<number>()
    for (const [place, { read }] of this.types.entries()) {
      if (!Array.isArray(read)) continue
      if (read[0] === 'live') {
        found.add(place)
        continue
      }
      for (const ref of getRefs(read)) getOrCreate(holders, this.resolve(ref), () => []).push(place)
    }
    // This loop also goes over the types that it adds
    for (const place of found) {
      for (const holder of holders.get(place) ?? []) found.add(holder)
    }
    return found
  }

  private resolve(ref: Ref): Ref {
    let target = ref
    while (typeof target === 'number') {
      const read = this.types[target]?.read
      assert(read !== undefined)
      if (Array.isArray(read)) return target
      target = read
    }
    return target
  }

  private getEntry(place: number): Entry {
    const read = this.types[place]?.read
    assert(Array.isArray(read))
    return read
  }
}

function getRefs(entry: Entry): Ref[] {
  const refs: Ref[] = []
  replaceRefs(entry, (ref) => {
    refs.push(ref)
    return ref
  })
  return refs
}

/** `entry` with `replace(ref)` instead of each type that it refers to */
function replaceRefs(entry: Entry, replace: (ref: Ref) => Ref): Entry {
  switch (entry[0]) {
    case 'object': {
      const [kind, fields, ...indexes] = entry
      return [
        kind,
        replaceFields(fields, replace),
        ...indexes.map(([key, value]) => pair(replace(key), replace(value))),
      ]
    }
    case 'list': {
      const [kind, first, rest, last = []] = entry
      if (rest === undefined) return [kind, first.map(replace)]
      return [kind, first.map(replace), replace(rest), last.map(replace)]
    }
    case 'map':
      return ['map', replace(entry[1]), replace(entry[2])]
    case 'set':
      return ['set', replace(entry[1])]
    case 'union': {
      const [kind, ...members] = entry
      return [kind, ...members.map(replace)]
    }
    case 'live':
      return ['live', entry[1], replaceFields(entry[2], replace)]
    default:
      return entry
  }
}

function replaceFields(fields: Record<string, Ref>, replace: (ref: Ref) => Ref): Record<string, Ref> {
  return Object.fromEntries(Object.entries(fields).map(([name, ref]) => [name, replace(ref)]))
}

function pair(key: Ref, value: Ref): [Ref, Ref] {
  return [key, value]
}
