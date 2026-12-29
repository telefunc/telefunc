export { LaterCheck }

import type { TelefuncId } from '../../../shared/TelefuncId.js'
import { refuse, type ShieldRefusal } from './ShieldRefusal.js'
import { keepFieldsOf } from './types/keepFieldsOf.js'
import type { LiveType } from './types/LiveType.js'
import { readValue, refuseUndeclared, type ReadUndeclared } from './types/readValue.js'
import { Refusal } from './types/Refusal.js'
import type { Type } from './types/Type.js'
import { UnionType } from './types/UnionType.js'

type Sent = { name: string; type: Type; value: unknown }

/** Checks what a page sends later on to a function, a channel, or an object of a package. The names are `args` and
 *  `return` for a function, else those that its type declares at `[TELEFUNC_SHIELDS]`. */
class LaterCheck {
  private readonly types: LiveType[] = []

  /** `isUnchecked`: see `isUnchecked()` in check.ts. */
  constructor(
    readonly telefuncId: TelefuncId,
    readonly isUnchecked = false,
  ) {}

  /** A value can be at several places: it accepts what the type of one of them accepts. */
  addType(type: LiveType): void {
    if (!this.types.includes(type)) this.types.push(type)
  }

  /** Whether a type declares `name`: anything is accepted otherwise. */
  has(name: string): boolean {
    return this.getType(name) !== undefined
  }

  /** Throws a `ShieldRefusal` unless `value` is of its type. */
  check(name: string, value: unknown): void {
    const refusal = this.getRefusal(name, value)
    if (refusal) throw refusal
  }

  /** The same for a value that replaces `previous`, whose undeclared fields may stay as they are. */
  checkChange(name: string, value: unknown, previous: unknown): void {
    const type = this.getType(name)
    if (!type) return
    const refusal = this.read({ name, type, value }, keepFieldsOf(previous, type))
    if (refusal) throw refusal
  }

  /** The `ShieldRefusal` that `check()` throws, `undefined` if `value` is of its type */
  getRefusal(name: string, value: unknown): ShieldRefusal | undefined {
    const type = this.getType(name)
    if (!type) return undefined
    return this.read({ name, type, value }, refuseUndeclared)
  }

  private read({ name, type, value }: Sent, readUndeclared: ReadUndeclared): ShieldRefusal | undefined {
    const read = readValue(type, value, readUndeclared)
    if (!(read instanceof Refusal)) return undefined
    return refuse(this.telefuncId, { subject: `the \`${name}\` of a value`, value, issues: [read.toIssue()] })
  }

  private getType(name: string): Type | undefined {
    const types = this.types.map((type) => type.getLater(name)).filter((type) => type !== undefined)
    if (types.length < 2) return types[0]
    return new UnionType(() => types)
  }
}
