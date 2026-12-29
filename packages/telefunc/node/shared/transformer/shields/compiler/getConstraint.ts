export { getConstraint, isPrimitive }

import { TypeFlags, type Checker, type IntersectionType, type Type } from 'typescript/sync'
import { getAt } from '../../../../../utils/getAt.js'
import type { Questions } from './Program.js'

/** What `type` is once each type parameter in it is replaced by its constraint, and an intersection by what it amounts to:
 *  `string` for the `T` of `<T extends string>`. `undefined` if TypeScript can't tell exactly, as for `Pick<User, Key>`. */
function* getConstraint(type: Type, checker: Checker): Questions<Type | undefined> {
  if (type.isTypeParameter()) {
    const constraint = yield* checker.getConstraintOfTypeParameter.gen(type)
    return constraint ?? (yield* checker.getUnknownType.gen())
  }
  if (type.isIntersectionType()) {
    let hasTypeParameters = false
    for (const member of yield* type.getTypes.gen()) {
      const constraint = yield* getConstraint(member, checker)
      if (!constraint) return undefined
      if (constraint.id !== member.id) hasTypeParameters = true
    }
    if (!hasTypeParameters) return yield* simplify(type, checker)
  }
  // `Pick<User, Key>`, `Record<Key, number>`
  if (type.isMappedType() && (yield* isGeneric(yield* type.getConstraintType.gen()))) return undefined
  if (type.isIndexedAccessType()) {
    // `User[Key]` is one of `User`'s fields, but `T[Key]` can be anything.
    if (yield* isGeneric(yield* type.getObjectType.gen())) return undefined
    // `NoInfer<Key>` is a substitution type.
  } else if (!type.isSubstitutionType() && (yield* isGeneric(type))) return undefined
  // Its constraint would be `${string}_ID` for `${Uppercase<string>}_ID`.
  if (type.isTemplateLiteralType() || type.isStringMappingType()) return type
  const constraint = (yield* checker.getBaseConstraintOfType.gen(type)) ?? type
  if (constraint.isIntersectionType()) return yield* simplify(constraint, checker)
  return constraint
}

/** `never` for `{ type: 'a' } & { type: 'b' }`, and `string` for `string & { __brand: 'UserId' }` */
function* simplify(intersection: IntersectionType, checker: Checker): Questions<Type> {
  const reduced = yield* checker.getReducedType.gen(intersection)
  if (!reduced.isIntersectionType()) return reduced
  const branded = (yield* reduced.getTypes.gen()).filter((member) => isPrimitive(member) || member.isTupleType())
  if (branded.length === 1) return getAt(branded, 0)
  return reduced
}

/** Whether TypeScript only knows the type once it knows the type parameters */
function* isGeneric(type: Type): Questions<boolean> {
  if (type.isUnionType() || type.isTemplateLiteralType()) {
    for (const member of yield* type.getTypes.gen()) if (yield* isGeneric(member)) return true
    return false
  }
  if (type.isStringMappingType()) return yield* isGeneric(yield* type.getTarget.gen())
  return (type.flags & TypeFlags.Instantiable) !== 0
}

function isPrimitive({ flags }: Type): boolean {
  return (flags & TypeFlags.Primitive) !== 0
}
