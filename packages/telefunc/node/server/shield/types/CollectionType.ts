export { CollectionType }

import { ListType } from './ListType.js'
import type { Type } from './Type.js'
import { REFUSED, type Walk } from './Walk.js'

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

  read(value: unknown, walk: Walk): unknown {
    if (!this.fits(value)) return walk.refuse(value, this)
    const items = [...value]
    const read = this.items.read(items, walk)
    if (read === items) return value
    if (read === REFUSED) return REFUSED
    return Reflect.construct(this.Collection, [read])
  }

  /** The serializer sends the items as one list. */
  inside(): readonly Type[] {
    return [this.items]
  }
}
