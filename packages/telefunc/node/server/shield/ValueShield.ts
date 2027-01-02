export { CHECKED_BY_TYPES, ValueShield }
export type { CheckedByTypes }

import type { TelefuncId } from '../../../shared/TelefuncId.js'
import { logRefusal, ShieldRefusal } from './ShieldRefusal.js'
import { scalars } from './types/scalars.js'
import { Mismatch } from './types/Mismatch.js'
import { readValue } from './types/readValue.js'
import type { ShieldedType } from './types/ShieldedType.js'
import type { Type } from './types/Type.js'
import { UnionType } from './types/UnionType.js'

const CHECKED_BY_TYPES = Symbol.for('telefunc.checkedByTypes')

type CheckedByTypes = { readonly [CHECKED_BY_TYPES]?: ValueShield }

/** Checks what a page or the server sends to a value, by the names declared at `[TELEFUNC_SHIELDS]`. */
class ValueShield {
  private readonly types: ShieldedType[] = []
  private fallback?: ValueShield

  constructor(
    readonly telefuncId: TelefuncId,
    readonly isUnchecked = false,
  ) {}

  /** A value can be at several places: it accepts what the type of one of them accepts. */
  addType(type: ShieldedType): void {
    if (!this.types.includes(type)) this.types.push(type)
  }

  /** The return type fills in only what the constructor left open. */
  attachTo(channel: { _shield?: ValueShield }): void {
    if (!channel._shield) channel._shield = this
    else if (channel._shield !== this) channel._shield.fallback = this
  }

  /** A join or return fills in missing types for that participant or page alone. */
  withFallback(types: ValueShield): ValueShield {
    const combined = new ValueShield(this.telefuncId, this.isUnchecked)
    combined.types.push(...this.types)
    combined.fallback = this.fallback?.withFallback(types) ?? types
    return combined
  }

  /** Whether a type says what `name` is. */
  has(name: string): boolean {
    if (this.fallback?.has(name)) return true
    return this.types.some((type) => type.getShield(name) !== undefined)
  }

  /** `value` without the fields that its type doesn't declare. Throws if the type is wrong. */
  check<T>(name: string, value: T): T {
    const result = this.read(name, value)
    if (!result) throw new ShieldRefusal()
    return result.value
  }

  /** As `check()`, but gives `null` if the type is wrong. The log says why. */
  read<T>(name: string, value: T): { value: T } | null {
    const type = this.getType(name)
    if (!type || type === scalars.any) {
      if (this.fallback) return this.fallback.read(name, value)
      return { value }
    }
    const result = readValue(type, value)
    if (!(result instanceof Mismatch)) return { value: result }
    const subject = `the \`${name}\` of a value`
    logRefusal(this.telefuncId, { subject, value, issues: [result.toIssue()] })
    return null
  }

  getType(name: string): Type | undefined {
    if (this.types.length <= 1) return this.types[0]?.getShield(name)
    const types = this.types.map((type) => type.getShield(name)).filter((type) => type !== undefined)
    if (types.length < 2) return types[0]
    return new UnionType(() => types)
  }
}
