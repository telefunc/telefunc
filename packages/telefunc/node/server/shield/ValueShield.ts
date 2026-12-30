export { ValueShield }

import type { TelefuncId } from '../../../shared/TelefuncId.js'
import { logRefusal, ShieldRefusal } from './ShieldRefusal.js'
import { keepFieldsOf } from './types/keepFieldsOf.js'
import { Mismatch } from './types/Mismatch.js'
import { readValue, refuseUndeclared } from './types/readValue.js'
import type { ShieldedType } from './types/ShieldedType.js'
import type { Type } from './types/Type.js'
import { UnionType } from './types/UnionType.js'

/** Checks what a page sends to one function, one channel, or one object of a package. The names are `args` and `return`
 *  for a function, else those that its type declares at `[TELEFUNC_SHIELDS]`, such as a channel's `data`. */
class ValueShield {
  private readonly types: ShieldedType[] = []

  constructor(
    readonly telefuncId: TelefuncId,
    readonly isUnchecked = false,
  ) {}

  /** A value can be at several places: it accepts what the type of one of them accepts. */
  addType(type: ShieldedType): void {
    if (!this.types.includes(type)) this.types.push(type)
  }

  /** Whether a type says what `name` is. */
  has(name: string): boolean {
    return this.types.some((type) => type.getShield(name) !== undefined)
  }

  /** Throws a `ShieldRefusal` if it refuses `value`. */
  check(name: string, value: unknown): void {
    if (this.refuses(name, value)) throw new ShieldRefusal()
  }

  /** Whether `value` isn't of the type that `name` has. The server's log says why. */
  refuses(name: string, value: unknown): boolean {
    const type = this.getType(name)
    if (!type) return false
    const result = readValue(type, value, refuseUndeclared)
    return this.logIfMismatch(subjectOf(name), value, result)
  }

  /** `check()` for a value that replaces `previous`: the fields that the type doesn't declare may stay as they are. */
  checkChange(name: string, value: unknown, previous: unknown): void {
    const type = this.getType(name)
    if (!type) return
    const result = readValue(type, value, keepFieldsOf(previous, type))
    if (this.logIfMismatch(subjectOf(name), value, result)) throw new ShieldRefusal()
  }

  private logIfMismatch(subject: string, value: unknown, result: unknown): boolean {
    if (!(result instanceof Mismatch)) return false
    logRefusal(this.telefuncId, { subject, value, issues: [result.toIssue()] })
    return true
  }

  getType(name: string): Type | undefined {
    const types = this.types.map((type) => type.getShield(name)).filter((type) => type !== undefined)
    if (types.length < 2) return types[0]
    return new UnionType(() => types)
  }
}

function subjectOf(name: string): string {
  return `the \`${name}\` of a value`
}
