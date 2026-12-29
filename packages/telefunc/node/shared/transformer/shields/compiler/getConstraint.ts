export { getConstraint }

import { TypeFlags, type Checker, type Type } from 'typescript/sync'
import type { Questions } from './Program.js'

/** What `type` is once each type parameter in it is replaced by its constraint: `string` for the `T` of
 *  `<T extends string>`. `undefined` if TypeScript can't tell exactly, as for `Pick<User, Key>`. */
function* getConstraint(type: Type, checker: Checker): Questions<Type | undefined> {
  if (type.isTypeParameter()) {
    const constraint = yield* checker.getConstraintOfTypeParameter.gen(type)
    return constraint ?? (yield* checker.getUnknownType.gen())
  }
  if (type.isIntersectionType()) {
    for (const member of yield* type.getTypes.gen()) if (!(yield* getConstraint(member, checker))) return undefined
  }
  // `Pick<User, Key>`, `Record<Key, number>`
  if (type.isMappedType() && (yield* isGeneric(yield* type.getConstraintType.gen()))) return undefined
  if (type.isIndexedAccessType()) {
    // `User[Key]` is one of `User`'s fields, but `T[Key]` can be anything.
    if (yield* isGeneric(yield* type.getObjectType.gen())) return undefined
    // `NoInfer<Key>` is a substitution type.
  } else if (!type.isSubstitutionType() && (yield* isGeneric(type))) return undefined
  return (yield* checker.getBaseConstraintOfType.gen(type)) ?? type
}

/** Whether TypeScript only knows the type once it knows the type parameters */
function* isGeneric(type: Type): Questions<boolean> {
  if (type.isUnionType() || type.isTemplateLiteralType()) {
    for (const member of yield* type.getTypes.gen()) if (yield* isGeneric(member)) return true
    return false
  }
  return (type.flags & TypeFlags.Instantiable) !== 0
}
