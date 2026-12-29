export { LiveTypeFinder, getLiveTypes }

import { isObject } from '../../../../utils/isObject.js'
import { LiveType } from './LiveType.js'
import type { Type } from './Type.js'
import { UnionType } from './UnionType.js'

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
    const types = this.types.get(parent)?.flatMap((type) => type.inside(parent, key)) ?? this.rootTypes
    this.rootTypes = []
    if (types.length === 0) return []
    if (value instanceof Map || value instanceof Set) {
      this.rootTypes = types.flatMap((type) => type.inside(value, ''))
    } else if (isObject(value)) {
      this.types.set(value, types)
    }
    return types.flatMap(getLiveTypes)
  }
}

function getLiveTypes(type: Type): LiveType[] {
  if (type instanceof LiveType) return [type]
  // `(() => void) | null`
  if (type instanceof UnionType) return type.parts.flatMap(getLiveTypes)
  return []
}
