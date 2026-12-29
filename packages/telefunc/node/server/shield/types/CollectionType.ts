export { CollectionType }

import type { Check } from './Check.js'
import { ListType } from './ListType.js'
import { Refusal } from './Refusal.js'
import type { Part, Type } from './Type.js'

type Collection = typeof Map | typeof Set

/** A `Map` or a `Set`. `defineItem()` gives the type of each item, which is `[key, value]` for a `Map`. */
class CollectionType implements Type {
  readonly name: string
  private readonly items: ListType

  constructor(
    private readonly Collection: Collection,
    defineItem: () => Type,
  ) {
    this.name = Collection.name.toLowerCase()
    this.items = new ListType(() => ({ first: [], rest: defineItem() }))
  }

  fits(value: unknown): value is Iterable<unknown> {
    return value instanceof this.Collection
  }

  read(value: unknown, check: Check): unknown {
    if (!this.fits(value)) return new Refusal(value, this)
    const items = [...value]
    const read = this.items.read(items, check)
    if (read instanceof Refusal) return read
    if (read === items) return value
    return Reflect.construct(this.Collection, [read])
  }

  getParts(value: unknown): Part[] {
    if (!this.fits(value)) return []
    return this.items.getParts([...value])
  }
}
