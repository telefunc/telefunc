export { LaterCheck }

import type { TelefuncId } from '../../../shared/TelefuncId.js'
import { refuse, type ShieldRefusal } from './ShieldRefusal.js'
import { Check, refuseUndeclared, type ReadUndeclared } from './types/Check.js'
import { keepFieldsOf } from './types/keepFieldsOf.js'
import type { LiveType } from './types/LiveType.js'
import { Refusal } from './types/Refusal.js'
import type { Type } from './types/Type.js'
import { UnionType } from './types/UnionType.js'

type Sent = { name: string; type: Type; value: unknown }

/** Checks what a page sends later on to a function, a channel, or an object of a package. The names are `args` and
 *  `return` for a function, else those that its type declares at `[TELEFUNC_SHIELDS]`. */
class LaterCheck {
  private readonly types: LiveType[] = []

  constructor(readonly telefuncId: TelefuncId) {}

  /** A value can be at several places: it accepts what the type of one of them accepts. */
  addType(type: LiveType): void {
    if (!this.types.includes(type)) this.types.push(type)
  }

  /** Whether `name` has a type: anything is accepted otherwise. */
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
    const read = new Check(readUndeclared).read(type, value)
    if (!(read instanceof Refusal)) return undefined
    return refuse(this.telefuncId, { subject: `the \`${name}\` of a value`, value, issues: [read.toIssue()] })
  }

  private getType(name: string): Type | undefined {
    const types: Type[] = []
    for (const live of this.types) {
      const type = live.getLater(name)
      if (!type) return undefined
      types.push(type)
    }
    if (types.length < 2) return types[0]
    return new UnionType(() => types)
  }
}
