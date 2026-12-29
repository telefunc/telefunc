export { ValueShield }

import type { TelefuncId } from '../../../shared/TelefuncId.js'
import { isEnabled } from './isEnabled.js'
import { logRefusal, ShieldRefusal } from './ShieldRefusal.js'
import type { ShieldedValues } from './types/Check.js'
import { keepFieldsOf } from './types/keepFieldsOf.js'
import { Mismatch } from './types/Mismatch.js'
import { readValue, refuseUndeclared } from './types/readValue.js'
import type { ShieldedType } from './types/ShieldedType.js'
import type { Type } from './types/Type.js'
import { UnionType } from './types/UnionType.js'

const UNTYPED =
  'Expected none, as the function has neither TypeScript types nor a shield(), see https://telefunc.com/shield'

/** Checks what a page sends to one function, one channel, or one object of a package. The names are `args` and `return`
 *  for a function, else those that its type declares at `[TELEFUNC_SHIELDS]`, such as a channel's `data`. */
class ValueShield {
  private readonly types: ShieldedType[] = []

  constructor(
    readonly telefuncId: TelefuncId,
    private readonly isUnchecked = false,
  ) {}

  /** A value can be at several places: it accepts what the type of one of them accepts. */
  addType(type: ShieldedType): void {
    if (!this.types.includes(type)) this.types.push(type)
  }

  /** Whether a type says what `name` is. */
  has(name: string): boolean {
    return this.getType(name) !== undefined
  }

  /** Throws a `ShieldRefusal` if it refuses `value`. */
  check(name: string, value: unknown): void {
    if (this.refuses(name, value)) throw new ShieldRefusal()
  }

  /** Whether `value` isn't of the type that `name` has. The server's log says why. */
  refuses(name: string, value: unknown): boolean {
    const type = this.getType(name)
    if (!type) return false
    return this.isRefused(subjectOf(name), value, readValue(type, value, refuseUndeclared))
  }

  /** `check()` for a value that replaces `previous`: the fields that the type doesn't declare may stay as they are. */
  checkChange(name: string, value: unknown, previous: unknown): void {
    const type = this.getType(name)
    if (!type) return
    const read = readValue(type, value, keepFieldsOf(previous, type))
    if (this.isRefused(subjectOf(name), value, read)) throw new ShieldRefusal()
  }

  /** Throws a `ShieldRefusal` if a page can't call the function with `args`. `shielded` has the functions and channels
   *  that are in them. */
  checkArguments(args: unknown[], shielded?: ShieldedValues): void {
    const type = this.getType('args')
    if (type) {
      const read = readValue(type, args, refuseUndeclared, shielded)
      if (this.isRefused('the arguments', args, read)) throw new ShieldRefusal()
      return
    }
    // Nothing says what the arguments should be, so the function takes none.
    if (args.length === 0 || this.isUnchecked || !isEnabled()) return
    logRefusal(this.telefuncId, { subject: 'the arguments', value: args, issues: [{ message: UNTYPED }] })
    throw new ShieldRefusal()
  }

  private isRefused(subject: string, value: unknown, read: unknown): boolean {
    if (!(read instanceof Mismatch)) return false
    logRefusal(this.telefuncId, { subject, value, issues: [read.toIssue()] })
    return true
  }

  private getType(name: string): Type | undefined {
    const types = this.types.map((type) => type.getShield(name)).filter((type) => type !== undefined)
    if (types.length < 2) return types[0]
    return new UnionType(() => types)
  }
}

function subjectOf(name: string): string {
  return `the \`${name}\` of a value`
}
