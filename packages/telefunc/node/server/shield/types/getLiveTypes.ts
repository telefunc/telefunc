export { getLiveTypes }

import { LiveType } from './LiveType.js'
import type { Type } from './Type.js'
import { UnionType } from './UnionType.js'

/** The types of `value` that say what a page sends for it later on: that of the function in `(() => void) | null` */
function getLiveTypes(type: Type, value: unknown): LiveType[] {
  if (type instanceof LiveType) return [type]
  if (type instanceof UnionType) return type.getMembers(value).flatMap((member) => getLiveTypes(member, value))
  return []
}
