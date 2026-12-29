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
  | { kind: 'const'; value: string | number | boolean }
  | { kind: 'bigint'; digits: string }
  | { kind: 'template'; texts: string[]; placeholders: string[] }
  | { kind: 'object'; fields: Record<string, Ref>; indexes?: { key: Ref; value: Ref }[] }
  | { kind: 'list'; first: Ref[]; rest?: Ref; last?: Ref[] }
  | { kind: 'map'; key: Ref; value: Ref }
  | { kind: 'set'; item: Ref }
  | { kind: 'union'; members: Ref[] }
  | { kind: 'live'; value: Ref; later: Record<string, Ref> }
  | { kind: 'unreadable'; reason: string }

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
    switch (entry.kind) {
      case 'const':
        return new ConstType(entry.value)
      case 'bigint':
        return new ConstType(BigInt(entry.digits))
      case 'template':
        return new TemplateType(entry.texts, entry.placeholders)
      case 'object':
        return new ObjectType(() => ({
          fields: new Map(Object.entries(entry.fields).map(([key, ref]) => [key, this.get(ref)])),
          indexes: entry.indexes?.map(({ key, value }) => ({ key: this.get(key), value: this.get(value) })),
        }))
      case 'list':
        return new ListType(() => ({
          first: this.getAll(entry.first),
          rest: this.getOptional(entry.rest),
          last: this.getAll(entry.last ?? []),
        }))
      case 'map':
        return new CollectionType(Map, () => new ListType(() => ({ first: this.getAll([entry.key, entry.value]) })))
      case 'set':
        return new CollectionType(Set, () => this.get(entry.item))
      case 'union':
        return new UnionType(() => this.getAll(entry.members))
      case 'live':
        return new LiveType(this.get(entry.value), (name) => this.getOptional(entry.later[name]))
      case 'unreadable':
        return new UnreadableType(entry.reason)
    }
  }

  private getOptional(ref: Ref | undefined): Type | undefined {
    if (ref === undefined) return undefined
    return this.get(ref)
  }

  private getAll(refs: readonly Ref[]): Type[] {
    return refs.map((ref) => this.get(ref))
  }
}
