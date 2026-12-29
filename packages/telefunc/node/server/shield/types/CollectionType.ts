export { CollectionType }

import type { Check } from './Check.js'
import { ListType } from './ListType.js'
import { Mismatch } from './Mismatch.js'
import type { Part, Type } from './Type.js'

type Collection = typeof Map | typeof Set

/** A `Map` or a `Set`. `defineItem()` gives the type of each item, which is `[key, value]` for a `Map`. */
class CollectionType implements Type {
  readonly name: string
  /** The type of the list that iterating it gives */
  readonly items: ListType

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

  check(value: unknown, check: Check): Mismatch | undefined {
    if (!this.fits(value)) return new Mismatch(value, this)
    return this.items.check([...value], check)
  }

  getParts(value: unknown): Part[] {
    if (!this.fits(value)) return []
    return this.items.getParts([...value])
  }
}
