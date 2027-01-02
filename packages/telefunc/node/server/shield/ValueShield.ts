export { CHECKED_BY_TYPES, ValueShield }
export type { CheckedByTypes }

import type { TelefuncId } from '../../../shared/TelefuncId.js'
import { logRefusal, ShieldRefusal } from './ShieldRefusal.js'
import { Mismatch } from './types/Mismatch.js'
import { readValue } from './types/readValue.js'
import { scalars } from './types/scalars.js'
import type { ShieldedType } from './types/ShieldedType.js'
import type { Type } from './types/Type.js'
import { UnionType } from './types/UnionType.js'

const CHECKED_BY_TYPES = Symbol.for('telefunc.checkedByTypes')

interface CheckedByTypes {
  /** Receives the checks declared by the type of the call that made this value. */
  readonly [CHECKED_BY_TYPES]: { types?: ValueShield }
}

/** Checks what a page or the server sends to a value, by the names declared at `[TELEFUNC_SHIELDS]`. */
class ValueShield {
  private readonly types: ShieldedType[] = []
  private fromCalls = false

  constructor(
    readonly telefuncId: TelefuncId,
    readonly isUnchecked = false,
  ) {}

  /** A value can inherit another's checks without changing them. */
  static forCall(telefuncId: TelefuncId, type: ShieldedType, previous?: ValueShield): ValueShield {
    if (previous?.types.includes(type)) return previous
    const shield = new ValueShield(telefuncId)
    shield.fromCalls = true
    if (previous) shield.types.push(...previous.types)
    shield.addType(type)
    return shield
  }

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

  /** As `check()`, but gives `null` if the type is wrong. The log says why. */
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
    if (this.types.length === 1) return this.types[0]?.getShield(name)
    // A generic helper's type parameter can be unknown until its caller supplies a type.
    const types: Type[] = []
    for (const member of this.types) {
      const type = member.getShield(name)
      if (this.fromCalls && type === scalars.any) continue
      if (type) types.push(type)
    }
    if (types.length < 2) return types[0]
    return new UnionType(() => types)
  }
}
