export { keepFieldsOf }

import { stringify } from '@brillout/json-serializer/stringify'
import { getOrCreate } from '../../../../utils/getOrCreate.js'
import { isObject } from '../../../../utils/isObject.js'
import { ObjectType } from './ObjectType.js'
import type { Type } from './Type.js'
import { UnionType } from './UnionType.js'
import { REFUSED, type Undeclared } from './Walk.js'

/** Lets an undeclared field stay as it is in `previous`, in any object of the same type: an item of a list may have
 *  moved. */
function keepFieldsOf(previous: unknown, type: Type): Undeclared {
  const kept = new Map<Type, Set<string>>()
  addKept(previous, [type], kept)
  return (object, key, field) => {
    if (kept.get(object)?.has(toText(key, field))) return field
    return REFUSED
  }
}

function addKept(value: unknown, types: readonly Type[], kept: Map<Type, Set<string>>): void {
  if (!isObject(value) || types.length === 0) return
  const members = new Set(types.flatMap(getMembers))
  for (const [key, field] of Object.entries(value)) {
    const fieldTypes: Type[] = []
    for (const member of members) {
      const declared = member.inside(value, key)
      fieldTypes.push(...declared)
      const isUndeclared = declared.length === 0 && member instanceof ObjectType
      if (isUndeclared) getOrCreate(kept, member, () => new Set()).add(toText(key, field))
    }
    addKept(field, fieldTypes, kept)
  }
}

function getMembers(type: Type): readonly Type[] {
  if (type instanceof UnionType) return type.parts.flatMap(getMembers)
  return [type]
}

function toText(key: string, field: unknown): string {
  return stringify([key, field])
}
