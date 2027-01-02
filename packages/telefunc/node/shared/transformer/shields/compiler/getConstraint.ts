export { getConstraint, leaveOutMixed }

import { SignatureKind, TypeFlags, type Checker, type IntersectionType, type Type } from 'typescript/async'
import type { FoundType, Reason } from './FoundTypes.js'
import type { Program } from './Program.js'

/** What `type` is once each type parameter in it is replaced by its constraint, and an intersection by what it amounts to:
 *  `string` for the `T` of `<T extends string>`. If that isn't exact, as for `Pick<User, Key>`, the reason. */
async function getConstraint(type: Type, program: Program, found?: FoundType): Promise<Type | Reason> {
  const { checker } = program
  if (await isOpen(type)) return 'depends on a type parameter'
  if (type.isTypeParameter()) {
    const constraint = await checker.getConstraintOfTypeParameter(type)
    return constraint ?? checker.getUnknownType()
  }
  let constraint = type
  if (await isVariable(type)) constraint = (await checker.getBaseConstraintOfType(type)) ?? type
  if (found && constraint.id !== type.id) found.parameter = true
  if (constraint.isIntersectionType()) return readIntersection(constraint, program)
  return constraint
}

/** Whether the constraints of its type parameters don't say exactly what `type` is */
async function isOpen(type: Type): Promise<boolean> {
  if (type.isTypeParameter()) return false
  // `NoInfer<Key>` is as good as `Key`.
  if (type.isSubstitutionType()) return false
  if (type.isIntersectionType()) return some(await type.getTypes(), isOpen)
  // `Pick<User, Key>`, `Record<Key, number>`
  if (type.isMappedType()) return isGeneric(await type.getConstraintType())
  // `User[Key]` is one of `User`'s fields, but `T[Key]` can be anything.
  if (type.isIndexedAccessType()) return isGeneric(await type.getObjectType())
  return isGeneric(type)
}

/** Whether TypeScript only knows the type once it knows the type parameters */
async function isGeneric(type: Type): Promise<boolean> {
  if (type.isUnionType() || type.isTemplateLiteralType()) return some(await type.getTypes(), isGeneric)
  if (type.isStringMappingType()) return isGeneric(await type.getTarget())
  return (type.flags & TypeFlags.Instantiable) !== 0
}

/** Whether `type` can have a constraint: `User[Key]`, `[...T]`, `T & { id: number }` */
async function isVariable(type: Type): Promise<boolean> {
  if (type.isIntersectionType()) return some(await type.getTypes(), isVariable)
  return type.isTupleType() || (type.flags & TypeFlags.InstantiableNonPrimitive) !== 0
}

/** Narrowing `number | Filter` to `Filter` can leave `(number & Filter) | Filter`. Alone the first looks branded.
 *  Keep intersections of plain objects: `A & { y: string }` declares a field that `A` alone doesn't. */
async function leaveOutMixed(members: readonly Type[], program: Program): Promise<readonly Type[]> {
  const kept = new Set(members)
  for (const type of members) {
    if (!type.isIntersectionType()) continue
    const parts = await type.getTypes()
    if (!(await some(parts, (part) => isBase(part, program)))) continue
    const others = [...kept].filter((other) => other !== type)
    if (await some(others, (other) => program.checker.isTypeAssignableTo(type, other))) kept.delete(type)
  }
  return [...kept]
}

/** One type is the base of the others, such as `string`, `[number, number]` or `Date`, and the others are brands on it. An
 *  intersection of plain objects has no base: it's one object. */
async function readIntersection(intersection: IntersectionType, program: Program): Promise<Type | Reason> {
  const { checker } = program
  // `never` for `{ type: 'a' } & { type: 'b' }`
  const reduced = await checker.getReducedType(intersection)
  if (!reduced.isIntersectionType()) return reduced
  const members = await reduced.getTypes()
  const areBases = await Promise.all(members.map((member) => isBase(member, program)))
  const bases = members.filter((_, i) => areBases[i])
  const [base] = bases
  if (!base) return reduced
  if (bases.length === 1) {
    const brands = members.filter((member) => member !== base)
    const isBranded = await every(brands, (brand) => isBrand(brand, base, checker))
    if (isBranded && (isPrimitive(base) || base.isTupleType())) return base
    if (isBranded) return reduced
  } else if (bases.length === members.length) {
    const narrowest = await findNarrowest(bases, checker)
    if (narrowest) return narrowest
  }
  // No text is a `Date` too
  if (bases.filter(isPrimitive).length === 1) return checker.getNeverType()
  return 'can only be checked by TypeScript'
}

/** `File & Blob` is a `File`. */
async function findNarrowest(types: readonly Type[], checker: Checker): Promise<Type | undefined> {
  const areNarrowest = await Promise.all(
    types.map((type) => every(types, (other) => checker.isTypeAssignableTo(type, other))),
  )
  return types[areNarrowest.indexOf(true)]
}

async function isBase(type: Type, { checker, namedTypes }: Program): Promise<boolean> {
  if (isPrimitive(type) || type.isTupleType()) return true
  const name = await namedTypes.find(type, await checker.getPropertiesOfType(type))
  return name !== undefined && name !== 'function'
}

/** Whether `type` says nothing about a value of `base`, as `{ __brand: 'UserId' }`: TypeScript alone knows such a field. */
async function isBrand(type: Type, base: Type, checker: Checker): Promise<boolean> {
  const [fields, indexes, signatures, own, isArray] = await Promise.all([
    checker.getPropertiesOfType(type),
    checker.getIndexInfosOfType(type),
    checker.getSignaturesOfType(type, SignatureKind.Call),
    checker.getApparentType(base).then((apparent) => checker.getPropertiesOfType(apparent)),
    checker.isArrayType(base),
  ])
  if (indexes.length > 0 || signatures.length > 0) return false
  const names = new Set<string>(own.map(({ escapedName }) => escapedName))
  return fields.every(({ escapedName }) => {
    // `string[] & { 0: string }`: `ListReader` reads the first item.
    if (isArray && escapedName === '0') return true
    return !names.has(escapedName) && Number.isNaN(Number(escapedName))
  })
}

function isPrimitive({ flags }: Type): boolean {
  return (flags & TypeFlags.Primitive) !== 0
}

async function some(types: readonly Type[], is: (type: Type) => Promise<boolean>): Promise<boolean> {
  const answers = await Promise.all(types.map(is))
  return answers.includes(true)
}

async function every(types: readonly Type[], is: (type: Type) => Promise<boolean>): Promise<boolean> {
  const answers = await Promise.all(types.map(is))
  return !answers.includes(false)
}
