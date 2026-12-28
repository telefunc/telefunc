export { isTooLarge }

import { ts } from 'ts-morph'
import { isObjectType } from './isObjectType.js'

/** How deep the arguments of a type may be nested: `Map<string, Box<number>>` has a depth of 2. */
const MAX_DEPTH = 10
/** Real types have fewer types inside: the largest input of a Prisma client of 300 models has 18,000. */
const MAX_TYPES = 50_000

/** A generic type can contain larger and larger instances of itself, without an end.
 *  `count` is the number of types found so far. */
function isTooLarge(type: ts.Type, count: number, checker: ts.TypeChecker): boolean {
  return count >= MAX_TYPES || isDeep(type, MAX_DEPTH, [], checker)
}

/** Whether the type's arguments are nested at least `depth` deep. */
function isDeep(type: ts.Type, depth: number, outer: ts.Type[], checker: ts.TypeChecker): boolean {
  if (depth === 0) return true
  // `type Tree = Map<string, Tree>` is an argument of itself
  if (outer.includes(type)) return false
  return getArguments(type, checker).some((argument) => isDeep(argument, depth - 1, [...outer, type], checker))
}

function getArguments(type: ts.Type, checker: ts.TypeChecker): readonly ts.Type[] {
  if (type.aliasTypeArguments) return type.aliasTypeArguments
  if (isReference(type)) return checker.getTypeArguments(type)
  return []
}

function isReference(type: ts.Type): type is ts.TypeReference {
  return isObjectType(type) && (type.objectFlags & ts.ObjectFlags.Reference) !== 0
}
