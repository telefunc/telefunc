export { ValueShield }

import type { TelefuncId } from '../../../shared/TelefuncId.js'
import { logRefusal, ShieldRefusal } from './ShieldRefusal.js'
import { Mismatch } from './types/Mismatch.js'
import { readValue } from './types/readValue.js'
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

  /** `value` without the fields that its type doesn't declare. Throws if the type is wrong. */
  check<T>(name: string, value: T): T {
    const result = this.read(name, value)
    if (!result) throw new ShieldRefusal()
    return result.value
  }

  /** As `check()`, but `null` if the type is wrong, for what the page sends without waiting for an answer: the log says
   *  why. */
  read<T>(name: string, value: T): { value: T } | null {
    const type = this.getType(name)
    if (!type) return { value }
    const result = readValue(type, value)
    if (!(result instanceof Mismatch)) return { value: result }
    const subject = `the \`${name}\` of a value`
    logRefusal(this.telefuncId, { subject, value, issues: [result.toIssue()] })
    return null
  }

  getType(name: string): Type | undefined {
    const types = this.types.map((type) => type.getShield(name)).filter((type) => type !== undefined)
    if (types.length < 2) return types[0]
    return new UnionType(() => types)
  }
}
