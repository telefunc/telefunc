export { makeTable }
export type { ShieldTable }

import { assert } from '../../../../utils/assert.js'
import { getOrCreate } from '../../../../utils/getOrCreate.js'
import type { Entry, Ref } from '../../../server/shield/types/TypeTable.js'
import type { FoundTypes } from './compiler/TelefuncFileReader.js'
import type { FoundType } from './compiler/TypeQueue.js'
import { getRefs, replaceRefs } from './refs.js'

/** `telefunctions` gives the place of each one's type, by the name of its export. */
type ShieldTable = { entries: Entry[]; telefunctions: Map<string, Ref> }

/** Makes the table that the server reads. Most types that a telefunction returns stay out of it: the server only needs
 *  those that lead to a function or a channel. */
function makeTable({ types, telefunctions }: FoundTypes): ShieldTable {
  const maker = new TableMaker(types)
  const added = new Map<string, Ref>()
  for (const [name, ref] of telefunctions) added.set(name, maker.add(ref))
  return { entries: maker.getEntries(), telefunctions: added }
}

class TableMaker {
  /** The place in the table of each type that's in it, by its place among the types found */
  private readonly places = new Map<number, number>()
  private readonly withLiveValues: Set<number>

  constructor(private readonly types: readonly FoundType[]) {
    this.withLiveValues = this.findWithLiveValues()
  }

  /** Gives the type's place in the table. */
  add(ref: Ref): Ref {
    const target = this.resolve(ref)
    if (typeof target === 'string') return target
    if (!this.isUsed(target)) return 'any'
    return getOrCreate(this.places, target, () => this.places.size)
  }

  /** The types that were added, and those that they're made of */
  getEntries(): Entry[] {
    const entries: Entry[] = []
    // This loop also goes over the types that it adds
    for (const place of this.places.keys()) {
      entries.push(replaceRefs(this.getEntry(place), (ref) => this.add(ref)))
    }
    return entries
  }

  private isUsed(place: number): boolean {
    const position = this.types[place]?.position
    if (position === 'argument' || position === 'message') return true
    return this.withLiveValues.has(place) || this.isTag(place)
  }

  /** Whether it tells the members of a union apart: `{ type: 'text' } | { type: 'number' }` */
  private isTag(ref: Ref): boolean {
    const target = this.resolve(ref)
    if (typeof target === 'string') return target === 'null' || target === 'undefined'
    const entry = this.getEntry(target)
    if (entry.kind === 'union') return entry.members.every((member) => this.isTag(member))
    return entry.kind === 'const' || entry.kind === 'bigint'
  }

  /** The types of functions and channels, and all types that contain one */
  private findWithLiveValues(): Set<number> {
    const holders = new Map<Ref, number[]>()
    const found = new Set<number>()
    for (const [place, { read }] of this.types.entries()) {
      if (typeof read !== 'object') continue
      if (read.kind === 'live') {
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

  /** Follows a type that was found to be the same as another one. */
  private resolve(ref: Ref): Ref {
    let target = ref
    while (typeof target === 'number') {
      const read = this.types[target]?.read
      assert(read !== undefined)
      if (typeof read === 'object') return target
      target = read
    }
    return target
  }

  private getEntry(place: number): Entry {
    const read = this.types[place]?.read
    assert(typeof read === 'object')
    return read
  }
}
