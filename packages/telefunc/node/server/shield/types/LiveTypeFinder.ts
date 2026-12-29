export { LiveTypeFinder }

import { isObject } from '../../../../utils/isObject.js'
import { getInside } from './getInside.js'
import { getLiveTypes } from './getLiveTypes.js'
import type { LiveType } from './LiveType.js'
import type { Type } from './Type.js'

/** Finds the types of the functions and channels inside a value, while the serializer visits it, parents first. */
class LiveTypeFinder {
  private readonly types = new WeakMap<object, readonly Type[]>()
  /** The types of the root, then of each list that a `Map` or a `Set` becomes: their parent is a new object. */
  private rootTypes: readonly Type[]

  constructor(types: readonly Type[]) {
    this.rootTypes = types
  }

  /** Called once for each value that `parent` holds at `key`. */
  find(parent: object, key: string, value: unknown): LiveType[] {
    const types = this.getTypes(parent, key)
    this.rootTypes = []
    if (types.length === 0) return []
    if (value instanceof Map || value instanceof Set) this.rootTypes = getInside(types, value, '')
    else if (isObject(value)) this.types.set(value, types)
    return types.flatMap((type) => getLiveTypes(type, value))
  }

  private getTypes(parent: object, key: string): readonly Type[] {
    const types = this.types.get(parent)
    if (!types) return this.rootTypes
    return getInside(types, parent, key)
  }
}
