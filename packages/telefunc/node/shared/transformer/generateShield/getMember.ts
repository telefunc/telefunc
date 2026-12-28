export { getMember }

import { ts } from 'ts-morph'
import { assert } from '../../../../utils/assert.js'

/** The type of a member of a `__telefunc_Type`: see ./shieldTypes.ts */
function getMember(type: ts.Type, name: 'type' | 'parameters' | 'result' | 'inside', checker: ts.TypeChecker): ts.Type {
  const member = checker.getPropertyOfType(type, name)
  assert(member)
  return checker.getTypeOfSymbol(member)
}
