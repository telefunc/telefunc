export { getByHand, setByHand }
export type { ByHand }

import { getGlobalObject } from '../../../utils/getGlobalObject.js'
import type { Validated } from './schema/validateArguments.js'

/** A telefunction that the user passed to `shield()` */
type ByHand = {
  handler: Function
  validate: (args: unknown[]) => Validated<unknown[]> | Promise<Validated<unknown[]>>
}

const { shielded } = getGlobalObject('shield/byHand.ts', { shielded: new WeakMap<Function, ByHand>() })

/** Of the telefunction that `shield()` returned */
function getByHand(telefunction: Function): ByHand | undefined {
  return shielded.get(telefunction)
}

function setByHand(telefunction: Function, byHand: ByHand): void {
  shielded.set(telefunction, byHand)
}
