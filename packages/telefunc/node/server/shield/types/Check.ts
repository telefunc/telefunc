export { Check, DROPPED, refuseUndeclared, dropUndeclared, keepUndeclared }
export type { ReadUndeclared }

import { getOrCreate } from '../../../../utils/getOrCreate.js'
import { Refusal } from './Refusal.js'
import type { Type } from './Type.js'

/** What's read instead of a field that is left out */
const DROPPED = Symbol('dropped')

/** Reads a field that its object's type doesn't declare: gives the field, `DROPPED`, or a `Refusal`. */
type ReadUndeclared = (object: Type, key: string, field: unknown) => unknown
const refuseUndeclared: ReadUndeclared = (_object, _key, field) => new Refusal(field)
const dropUndeclared: ReadUndeclared = () => DROPPED
const keepUndeclared: ReadUndeclared = (_object, _key, field) => field

/** One check of one value. The types read the value, and ask here what to do with a field that they don't declare, and
 *  which member of a union a value is of. */
class Check {
  /** What `readOnce()` read */
  private readonly known = new Map<Type, Map<unknown, unknown>>()
  private strict: Check | undefined

  constructor(readonly readUndeclared: ReadUndeclared) {}

  /** The value that the telefunction gets, or a `Refusal` */
  read(type: Type, value: unknown): unknown {
    try {
      return type.read(value, this)
    } catch (err) {
      // The call stack is full: no value of an app is that deep.
      if (err instanceof RangeError) return new Refusal(value, { name: 'fewer levels' })
      throw err
    }
  }

  /** The same, but only once for each value: a union reads it as each member, so three unions inside each other would
   *  read it 2 * 2 * 2 times. */
  readOnce(type: Type, value: unknown): unknown {
    const known = getOrCreate(this.known, type, () => new Map<unknown, unknown>())
    return getOrCreate(known, value, () => this.read(type, value))
  }

  accepts(type: Type, value: unknown): boolean {
    return !(this.readOnce(type, value) instanceof Refusal)
  }

  /** The first of `types` that declares all fields of `value`, else the first one that accepts it */
  findBest(types: readonly Type[], value: unknown): Type | undefined {
    const strict = this.getStrict()
    return types.find((type) => strict.accepts(type, value)) ?? types.find((type) => this.accepts(type, value))
  }

  private getStrict(): Check {
    if (this.readUndeclared === refuseUndeclared) return this
    this.strict ??= new Check(refuseUndeclared)
    return this.strict
  }
}
