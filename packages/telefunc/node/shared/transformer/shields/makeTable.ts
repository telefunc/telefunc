export { makeTable }

import { assert } from '../../../../utils/assert.js'
import { getOrCreate } from '../../../../utils/getOrCreate.js'
import type { Entry, Ref } from '../../../server/shield/types/TypeTable.js'
import type { FoundType } from './compiler/FoundTypes.js'
import type { Call } from './compiler/readCalls.js'
import type { TelefuncFileTypes } from './compiler/readTypes.js'
import { getRefs, replaceRefs } from './refs.js'

/** `telefunctions` gives the place of each one's type, by the name of its export. */
type ShieldTable = { entries: Entry[]; telefunctions: Map<string, Ref>; calls: Call[] }

/** Makes the table that the server reads. Most types that a telefunction returns stay out of it: the server only needs
 *  those that lead to a function or a channel, and what tells them apart. */
function makeTable({ types, telefunctions, calls }: TelefuncFileTypes): ShieldTable {
  const maker = new TableMaker(types)
  const added = new Map<string, Ref>()
  for (const [name, ref] of telefunctions) added.set(name, maker.add(ref))
  const checked: Call[] = []
  for (const call of calls) {
    const ref = maker.addCall(call)
    if (ref !== undefined) checked.push({ ...call, ref })
  }
  return { entries: maker.finish(), telefunctions: added, calls: checked }
}

class TableMaker {
  private readonly tableIndex = new Map<number, number>()
  private readonly entries: Entry[] = []
  private readonly needed: Set<number>

  constructor(private readonly types: readonly FoundType[]) {
    this.needed = this.findNeeded()
  }

  addCall({ method, ref }: Call): Ref | undefined {
    if (typeof ref !== 'number') return
    const entry = this.types[ref]?.definition
    if (typeof entry !== 'object' || entry.kind !== 'shielded') return
    if (method === 'created') {
      if (entry.value !== 'channel' && entry.value !== 'broadcast') return
    } else if (entry.value !== 'instance') return

    // A join or return can supply the types that the opening left generic.
    const parts = Object.entries(entry.shields)
    const known = parts.filter(([, part]) => this.isConcrete(part))
    if (known.every(([, part]) => part === 'any')) return
    if (known.length === parts.length) return this.add(ref)
    return this.entries.push({ ...entry, shields: Object.fromEntries(known) }) - 1
  }

  private isConcrete(ref: Ref): boolean {
    const pending = new Set([ref])
    for (const child of pending) {
      if (typeof child === 'number' && this.types[child]?.parameter) return false
      const index = this.followAliases(child)
      if (typeof index !== 'number') continue
      const part = this.getEntry(index)
      if (part.kind === 'unreadable' && part.reason === 'depends on a type parameter') return false
      for (const nested of getRefs(part)) pending.add(nested)
    }
    return true
  }

  /** Reserve a slot before following references because a type can refer to itself. */
  add(ref: Ref): Ref {
    const source = this.followAliases(ref)
    if (typeof source === 'string') return source
    if (!this.isUsed(source)) return 'any'
    const known = this.tableIndex.get(source)
    if (known !== undefined) return known
    const index = this.entries.length
    this.tableIndex.set(source, index)
    this.entries.push(this.getEntry(source))
    return index
  }

  /** Each reference can append another entry to process. */
  finish(): Entry[] {
    for (const [index, entry] of this.entries.entries()) {
      this.entries[index] = replaceRefs(entry, (ref) => this.add(ref))
    }
    return this.entries
  }

  private isUsed(source: number): boolean {
    const position = this.types[source]?.position
    if (position === 'argument' || position === 'message') return true
    return this.needed.has(source)
  }

  private findNeeded(): Set<number> {
    const parents = new Map<number, number[]>()
    const needed = new Set<number>()
    for (const [index, { definition }] of this.types.entries()) {
      if (typeof definition !== 'object') continue
      if (definition.kind === 'shielded') {
        needed.add(index)
        continue
      }
      for (const ref of getRefs(definition)) {
        const child = this.followAliases(ref)
        if (typeof child === 'number') getOrCreate(parents, child, () => []).push(index)
      }
    }

    // Work up from functions and channels. The set visits each parent added during the loop once.
    const compared = new Set<number>()
    for (const index of needed) {
      if (this.getEntry(index).kind === 'union') compared.add(index)
      for (const parent of parents.get(index) ?? []) needed.add(parent)
    }

    // Work down from those unions because even a nested field can tell two members apart.
    for (const index of compared) {
      needed.add(index)
      for (const ref of getRefs(this.getEntry(index))) {
        const child = this.followAliases(ref)
        if (typeof child === 'number') compared.add(child)
      }
    }
    return needed
  }

  private followAliases(ref: Ref): Ref {
    while (typeof ref === 'number') {
      const definition = this.types[ref]?.definition
      assert(definition !== undefined)
      if (typeof definition === 'object') return ref
      ref = definition
    }
    return ref
  }

  private getEntry(index: number): Entry {
    const definition = this.types[index]?.definition
    assert(typeof definition === 'object')
    return definition
  }
}
