export { keepFieldsOf }

import { stringify } from '@brillout/json-serializer/stringify'
import { getOrCreate } from '../../../../utils/getOrCreate.js'
import { ObjectType } from './ObjectType.js'
import type { ReadUndeclared } from './readValue.js'
import { Mismatch } from './Mismatch.js'
import type { Type } from './Type.js'
import { walk } from './walk.js'

/** Accepts an undeclared field that `previous` has too, with the same content, in any object of the same type: an item
 *  of a list may have moved. */
function keepFieldsOf(previous: unknown, type: Type): ReadUndeclared {
  const kept = new Map<Type, Set<string>>()
  for (const [object, value] of walk(type, previous, ([type, value]) => type.getParts(value))) {
    if (!(object instanceof ObjectType)) continue
    const fields = getOrCreate(kept, object, () => new Set())
    for (const [key, field] of object.getUndeclared(value)) fields.add(stringify([key, field]))
  }
  return (key, field, objects) => {
    if (objects.some((object) => kept.get(object)?.has(stringify([key, field])))) return field
    return new Mismatch(field)
  }
}
