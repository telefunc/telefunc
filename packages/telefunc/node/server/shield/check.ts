export { setShields, getResultType, checkCall, checkReturnedCall }

import type { TelefuncId } from '../../../shared/TelefuncId.js'
import { assert } from '../../../utils/assert.js'
import { getGlobalObject } from '../../../utils/getGlobalObject.js'
import { getOrCreate } from '../../../utils/getOrCreate.js'
import { mapMaybePromise } from '../../../utils/mapMaybePromise.js'
import { getByHand, type ByHand } from './byHand.js'
import type { LaterCheck } from './LaterCheck.js'
import { refuse, type ShieldRefusal } from './refusal.js'
import { Check, keepUndeclared, refuseUndeclared } from './types/Check.js'
import { findLiveTypes } from './types/findLiveTypes.js'
import type { LiveType } from './types/LiveType.js'
import { Refusal } from './types/Refusal.js'
import type { Type } from './types/Type.js'
import { TypeTable, type Ref } from './types/TypeTable.js'

/** The types that the build found in a telefunc file, and which of them is the telefunction's */
type Shield = { file: { json: string }; ref: Ref }

/** What a page called, and with what */
type Call = {
  telefunction: Function
  args: unknown[]
  telefuncId: TelefuncId
  /** What checks the values that the page sends later on, for each function, channel, ... in `args` */
  sent: ReadonlyMap<unknown, LaterCheck>
}

/** `handler(...args)` is what's left to do. */
type Checked = { handler: Function; args: unknown[] } | ShieldRefusal
type MaybePromise<T> = T | Promise<T>

const UNTYPED =
  'Expected none, as the function has neither TypeScript types nor a shield(), see https://telefunc.com/shield'

// Global, as a development server can load this file several times. Each copy recognizes only the types it made itself.
const { shields } = getGlobalObject('shield/check.ts', { shields: new WeakMap<Function, Shield>() })
const tables = new WeakMap<Shield['file'], TypeTable>()

/** The build adds a call of it to each telefunc file: see generateShields.ts. */
function setShields(json: string, telefunctions: [telefunction: Function, ref: Ref][]): void {
  const file = { json }
  for (const [telefunction, ref] of telefunctions) shields.set(telefunction, { file, ref })
}

/** What leads to the functions and channels in what `telefunction` returns, if there may be any */
function getResultType(telefunction: Function): Type | undefined {
  return getType(telefunction)?.getLater('return')
}

/** Checks a page's call of a telefunction. From here on, what it sent with the call is checked too. */
function checkCall(call: Call): MaybePromise<Checked> {
  const { telefunction, args, telefuncId } = call
  const type = getType(telefunction)
  const argsType = type?.getLater('args')
  const byHand = getByHand(telefunction)
  if (byHand) {
    if (argsType) addSentTypes(call, argsType, new Check(keepUndeclared))
    return checkByHand(byHand, args, telefuncId)
  }
  if (argsType) return checkByType(call, argsType)
  return checkUntyped(telefunction, args, telefuncId)
}

/** Checks a page's call of a function that a telefunction returned. */
function checkReturnedCall(fn: Function, args: unknown[], later: LaterCheck): MaybePromise<Checked> {
  const byHand = getByHand(fn)
  if (byHand) return checkByHand(byHand, args, later.telefuncId)
  if (later.has('args')) return later.getRefusal('args', args) ?? { handler: fn, args }
  return checkUntyped(fn, args, later.telefuncId)
}

function checkByType(call: Call, type: Type): Checked {
  const { telefunction, args, telefuncId } = call
  const check = new Check(refuseUndeclared)
  const read = check.read(type, args)
  if (read instanceof Refusal) {
    return refuse(telefuncId, { subject: 'the arguments', value: args, issues: [read.toIssue()] })
  }
  assert(Array.isArray(read))
  addSentTypes(call, type, check)
  return { handler: telefunction, args: read }
}

function checkByHand({ handler, validate }: ByHand, args: unknown[], telefuncId: TelefuncId): MaybePromise<Checked> {
  return mapMaybePromise(validate(args), ({ value, issues }) => {
    if (issues) return refuse(telefuncId, { subject: 'the arguments', value: args, issues })
    return { handler, args: value }
  })
}

/** Nothing says what the arguments of `fn` should be, so it takes none. */
function checkUntyped(fn: Function, args: unknown[], telefuncId: TelefuncId): Checked {
  if (args.length === 0) return { handler: fn, args }
  return refuse(telefuncId, { subject: 'the arguments', value: args, issues: [{ message: UNTYPED }] })
}

/** From here on, what the page sends for the functions and channels in the arguments is checked. */
function addSentTypes({ args, sent }: Call, argsType: Type, check: Check): void {
  if (sent.size === 0) return
  for (const [value, type] of findLiveTypes(argsType, args, check)) sent.get(value)?.addType(type)
}

function getType(telefunction: Function): LiveType | undefined {
  const shield = shields.get(telefunction)
  if (!shield) return undefined
  const { file, ref } = shield
  return getOrCreate(tables, file, () => new TypeTable(file.json)).getLive(ref)
}
