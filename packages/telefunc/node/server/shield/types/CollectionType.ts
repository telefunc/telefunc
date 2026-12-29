export { CollectionType }

import type { ListType } from './ListType.js'
import { CompoundType, type Type } from './Type.js'
import { REFUSED, type Walk } from './Walk.js'

type Collection = typeof Map | typeof Set

/** A `Map` or a `Set`, made of the list that iterating it gives */
class CollectionType extends CompoundType<ListType> {
  readonly name: string

  constructor(
    private readonly Collection: Collection,
    define: () => ListType,
  ) {
    super(define)
    this.name = Collection.name.toLowerCase()
  }

  fits(value: unknown): value is Iterable<unknown> {
    return value instanceof this.Collection
  }

  read(value: unknown, walk: Walk): unknown {
    if (!this.fits(value)) return walk.refuse(value, this)
    const items = [...value]
    const read = this.parts.read(items, walk)
    if (read === items) return value
    if (read === REFUSED) return REFUSED
    return Reflect.construct(this.Collection, [read])
  }

  /** The serializer sends the items as one list. */
  inside(): readonly Type[] {
    return [this.parts]
  }
}
