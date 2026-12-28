export { isObjectType }

import { ts } from 'ts-morph'

function isObjectType(type: ts.Type): type is ts.ObjectType {
  return (type.flags & ts.TypeFlags.Object) !== 0
}
