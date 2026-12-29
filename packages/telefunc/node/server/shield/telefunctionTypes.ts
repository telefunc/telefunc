export { setShields, setUnchecked, getTelefunctionType, isUnchecked }

import { getGlobalObject } from '../../../utils/getGlobalObject.js'
import { getOrCreate } from '../../../utils/getOrCreate.js'
import { isShieldEnabled } from '../serverConfig.js'
import type { ShieldedType } from './types/ShieldedType.js'
import { TypeTable, type Ref } from './types/TypeTable.js'

/** The types that the build found in a telefunc file, and which of them is the telefunction's */
type Shield = { file: { json: string }; ref: Ref }

// Global, as a development server can load this file several times. Each copy recognizes only the types it made itself.
const { shields, unchecked } = getGlobalObject('shield/telefunctionTypes.ts', {
  shields: new WeakMap<Function, Shield>(),
  unchecked: new WeakSet<Function>(),
})
const tables = new WeakMap<Shield['file'], TypeTable>()

/** The build adds a call of it to each telefunc file: see generateShields.ts. */
function setShields(json: string, telefunctions: [telefunction: Function, ref: Ref][]): void {
  const file = { json }
  for (const [telefunction, ref] of telefunctions) shields.set(telefunction, { file, ref })
}

/** The build adds a call of it instead where `config.shield` turns the checks off. The server may not have the setting:
 *  `vite.config.ts` can be the only file that sets it. */
function setUnchecked(telefunctions: Function[]): void {
  for (const telefunction of telefunctions) unchecked.add(telefunction)
}

/** The type of a telefunction: its `args`, and its `return`, which says where the functions and channels in it are. */
function getTelefunctionType(telefunction: Function): ShieldedType | undefined {
  const shield = shields.get(telefunction)
  if (!shield || !isShieldEnabled()) return undefined
  const { file, ref } = shield
  return getOrCreate(tables, file, () => new TypeTable(file.json)).getShielded(ref)
}

/** Whether `config.shield` was off as the telefunction was built */
function isUnchecked(telefunction: Function): boolean {
  return unchecked.has(telefunction)
}
