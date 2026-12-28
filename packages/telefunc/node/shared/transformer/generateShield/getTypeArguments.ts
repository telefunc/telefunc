export { getTypeArguments }

import { ts } from 'ts-morph'
import { isObjectType } from './isObjectType.js'

/** `string` and `number` for `Map<string, number>`. */
function getTypeArguments(type: ts.Type, checker: ts.TypeChecker): readonly ts.Type[] {
  if (type.aliasTypeArguments) return type.aliasTypeArguments
  if (isReference(type)) return checker.getTypeArguments(type)
  return []
}

function isReference(type: ts.Type): type is ts.TypeReference {
  return isObjectType(type) && (type.objectFlags & ts.ObjectFlags.Reference) !== 0
}
