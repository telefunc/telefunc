export { setShields, setUnchecked, isUnchecked, getResultType, checkCall, checkReturnedCall }

import type { TelefuncId } from '../../../shared/TelefuncId.js'
import { assert } from '../../../utils/assert.js'
import { getGlobalObject } from '../../../utils/getGlobalObject.js'
import { getOrCreate } from '../../../utils/getOrCreate.js'
import { mapMaybePromise } from '../../../utils/mapMaybePromise.js'
import { isProduction } from '../../../utils/isProduction.js'
import { isShieldEnabled } from '../serverConfig.js'
import type { LaterCheck } from './LaterCheck.js'
import { refuse, type ShieldRefusal } from './ShieldRefusal.js'
import { findLiveTypes } from './types/findLiveTypes.js'
import type { LiveType } from './types/LiveType.js'
import { readValue, refuseUndeclared } from './types/readValue.js'
import { Refusal } from './types/Refusal.js'
import type { Type } from './types/Type.js'
import { TypeTable, type Ref } from './types/TypeTable.js'
import { getUserShield, type UserShield } from './userShield.js'

/** The types that the build found in a telefunc file, and which of them is the telefunction's */
type Shield = { file: { json: string }; ref: Ref }

/** What a page called, and with what */
type Call = {
  telefunction: Function
  args: unknown[]
  telefuncId: TelefuncId
  /** The functions, channels, ... in `args`, each with what checks the values that the page sends for it later on */
  sent: ReadonlyMap<unknown, LaterCheck>
}

/** The function to run and its arguments as the shield leaves them, or why the call is refused */
type Checked = { handler: Function; args: unknown[] } | ShieldRefusal
type MaybePromise<T> = T | Promise<T>

const UNTYPED =
  'Expected none, as the function has neither TypeScript types nor a shield(), see https://telefunc.com/shield'

// Global, as a development server can load this file several times. Each copy recognizes only the types it made itself.
const { shields, unchecked } = getGlobalObject('shield/check.ts', {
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

/** Whether `telefunction`, and the functions that it returns, take any arguments, unless a `shield()` checks them */
function isUnchecked(telefunction: Function): boolean {
  return unchecked.has(telefunction)
}

/** The type of what `telefunction` returns, which only says where the functions and channels in it are */
function getResultType(telefunction: Function): Type | undefined {
  return getType(telefunction)?.getLater('return')
}

/** Checks a page's call of a telefunction. From here on, what it sent with the call is checked too. */
function checkCall(call: Call): MaybePromise<Checked> {
  const { telefunction, args, telefuncId } = call
  const type = getType(telefunction)
  const argsType = type?.getLater('args')
  const userShield = getUserShield(telefunction)
  if (userShield) {
    if (argsType) addSentTypes(call, argsType)
    return checkByUser(userShield, args, telefuncId)
  }
  if (argsType) return checkByType(call, argsType)
  if (isUnchecked(telefunction)) return { handler: telefunction, args }
  return checkUntyped(telefunction, args, telefuncId)
}

/** Checks a page's call of a function that a telefunction returned. */
function checkReturnedCall(fn: Function, args: unknown, later: LaterCheck): MaybePromise<Checked> {
  if (!Array.isArray(args)) {
    const refusal = new Refusal(args, { name: 'array' })
    return refuse(later.telefuncId, { subject: 'the arguments', value: args, issues: [refusal.toIssue()] })
  }
  const userShield = getUserShield(fn)
  if (userShield) return checkByUser(userShield, args, later.telefuncId)
  if (later.has('args')) return later.getRefusal('args', args) ?? { handler: fn, args }
  if (later.isUnchecked) return { handler: fn, args }
  return checkUntyped(fn, args, later.telefuncId)
}

function checkByType(call: Call, type: Type): Checked {
  const { telefunction, args, telefuncId, sent } = call
  const read = readValue(type, args, refuseUndeclared, sent)
  if (read instanceof Refusal) {
    return refuse(telefuncId, { subject: 'the arguments', value: args, issues: [read.toIssue()] })
  }
  assert(Array.isArray(read))
  addSentTypes(call, type)
  return { handler: telefunction, args: read }
}

function checkByUser(
  { handler, validate }: UserShield,
  args: unknown[],
  telefuncId: TelefuncId,
): MaybePromise<Checked> {
  return mapMaybePromise(validate(args), ({ value, issues }) => {
    if (issues) return refuse(telefuncId, { subject: 'the arguments', value: args, issues })
    return { handler, args: value }
  })
}

/** Nothing says what the arguments of `fn` should be, so it takes none. */
function checkUntyped(fn: Function, args: unknown[], telefuncId: TelefuncId): Checked {
  if (args.length === 0 || !isEnabled()) return { handler: fn, args }
  return refuse(telefuncId, { subject: 'the arguments', value: args, issues: [{ message: UNTYPED }] })
}

/** From here on, what the page sends for the functions and channels in the arguments is checked. */
function addSentTypes({ args, sent }: Call, argsType: Type): void {
  if (sent.size === 0) return
  for (const [value, type] of findLiveTypes(argsType, args, sent)) sent.get(value)?.addType(type)
}

function getType(telefunction: Function): LiveType | undefined {
  const shield = shields.get(telefunction)
  if (!shield || !isEnabled()) return undefined
  const { file, ref } = shield
  return getOrCreate(tables, file, () => new TypeTable(file.json)).getLive(ref)
}

/** Asked at each call: the server file can set it after a telefunc file was loaded. */
function isEnabled(): boolean {
  return isShieldEnabled(!isProduction())
}
