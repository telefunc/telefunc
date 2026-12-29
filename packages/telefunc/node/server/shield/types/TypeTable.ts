export { TypeTable }
export type { Entry, Ref }

import { assert } from '../../../../utils/assert.js'
import { CollectionType } from './CollectionType.js'
import { ListType } from './ListType.js'
import { LiveType } from './LiveType.js'
import { ObjectType } from './ObjectType.js'
import { ConstType, getScalar, TemplateType, UnreadableType } from './scalars.js'
import type { Type } from './Type.js'
import { UnionType } from './UnionType.js'

/** A type by its place in the table, or by its name: `string`, `date`, or that of a package's type */
type Ref = number | string

/** What the build writes for a type, as JSON. Types can contain themselves, so they refer to each other. */
type Entry =
  | ['const', constant: string | number | boolean]
  | ['bigint', digits: string]
  | ['template', texts: string[], placeholders: string[]]
  | ['object', fields: Record<string, Ref>, ...indexes: [key: Ref, value: Ref][]]
  | ['list', first: Ref[], rest?: Ref, last?: Ref[]]
  | ['map', key: Ref, value: Ref]
  | ['set', item: Ref]
  | ['union', ...members: Ref[]]
  | ['live', value: Ref, later: Record<string, Ref>]
  | ['unreadable', reason: string]

/** The types of a file. Each is made when a value first reaches it, as most calls need few of a large library's. */
class TypeTable {
  private entries: readonly Entry[] | undefined
  private readonly types = new Map<number, Type>()

  constructor(private readonly json: string) {}

  get(ref: Ref): Type {
    if (typeof ref === 'string') return getScalar(ref)
    const known = this.types.get(ref)
    if (known) return known
    const type = this.make(this.getEntry(ref))
    this.types.set(ref, type)
    return type
  }

  /** The type of a function that a page may call */
  getLive(ref: Ref): LiveType {
    const type = this.get(ref)
    assert(type instanceof LiveType)
    return type
  }

  private getEntry(place: number): Entry {
    this.entries ??= JSON.parse(this.json) as Entry[]
    const entry = this.entries[place]
    assert(entry)
    return entry
  }

  private make(entry: Entry): Type {
    switch (entry[0]) {
      case 'const':
        return new ConstType(entry[1])
      case 'bigint':
        return new ConstType(BigInt(entry[1]))
      case 'template':
        return new TemplateType(entry[1], entry[2])
      case 'object': {
        const [, fields, ...indexes] = entry
        return this.makeObject(fields, indexes)
      }
      case 'list':
        return this.makeList(entry[1], entry[2], entry[3])
      case 'map':
        return this.makeMap(entry[1], entry[2])
      case 'set':
        return new CollectionType(Set, () => this.makeList([], entry[1]))
      case 'union': {
        const [, ...members] = entry
        return new UnionType(() => this.getAll(members))
      }
      case 'live':
        return this.makeLive(entry[1], entry[2])
      case 'unreadable':
        return new UnreadableType(entry[1])
    }
  }

  private makeObject(fields: Record<string, Ref>, indexes: [key: Ref, value: Ref][]): Type {
    return new ObjectType(() => ({
      fields: new Map(Object.entries(fields).map(([key, ref]) => [key, this.get(ref)])),
      indexes: indexes.map(([key, value]) => ({ key: this.get(key), value: this.get(value) })),
    }))
  }

  private makeList(first: Ref[], rest?: Ref, last: Ref[] = []): ListType {
    return new ListType(() => {
      const parts = { first: this.getAll(first), last: this.getAll(last) }
      if (rest === undefined) return parts
      return { ...parts, rest: this.get(rest) }
    })
  }

  private makeMap(key: Ref, value: Ref): Type {
    const item = this.makeList([key, value])
    return new CollectionType(Map, () => new ListType(() => ({ first: [], rest: item })))
  }

  private makeLive(value: Ref, later: Record<string, Ref>): Type {
    const refs = new Map(Object.entries(later))
    return new LiveType(this.get(value), (name) => {
      const ref = refs.get(name)
      if (ref === undefined) return undefined
      return this.get(ref)
    })
  }

  private getAll(refs: readonly Ref[]): Type[] {
    return refs.map((ref) => this.get(ref))
  }
}
