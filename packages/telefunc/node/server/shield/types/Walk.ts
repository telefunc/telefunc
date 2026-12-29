export { Walk, REFUSED, DROPPED, refuseUndeclared, dropUndeclared }
export type { Issue, Reading, Undeclared }

import { getOrCreate } from '../../../../utils/getOrCreate.js'
import { isProduction } from '../../../../utils/isProduction.js'
import { getTypeName } from './getTypeName.js'
import type { LiveType } from './LiveType.js'
import type { Type } from './Type.js'

const REFUSED = Symbol('refused')
/** Instead of a field that its object's type doesn't declare, where such fields are left out */
const DROPPED = Symbol('dropped')

/** What becomes of a field that its object's type doesn't declare: the field itself, `DROPPED` or `REFUSED` */
type Undeclared = (object: Type, key: string, field: unknown) => unknown
const refuseUndeclared: Undeclared = () => REFUSED
const dropUndeclared: Undeclared = () => DROPPED

/** Why a value is refused, in the form of Standard Schema */
type Issue = { message: string; path: PropertyKey[] }

/** What a type made of a value, or `REFUSED`, and what it noted on the way */
type Reading = Notes & { value: unknown }
type Notes = {
  /** What passes values later on (a function, a channel, ...), with its type */
  live: [value: unknown, type: LiveType][]
  /** How many undeclared fields were left out */
  dropped: number
}

/** One check of one value. It's told on the way in what the value holds, and on the way out where it was refused. */
class Walk {
  private notes: Notes = { live: [], dropped: 0 }
  private readonly readings = new Map<Type, Map<unknown, Reading>>()
  private refused: { value: unknown; expected: Type | undefined } | undefined
  /** From the inside out */
  private readonly path: PropertyKey[] = []

  constructor(private readonly undeclared: Undeclared) {}

  get live(): Notes['live'] {
    return this.notes.live
  }

  noteLive(value: unknown, type: LiveType): void {
    this.notes.live.push([value, type])
  }

  readUndeclared(object: Type, key: string, field: unknown): unknown {
    const read = this.undeclared(object, key, field)
    if (read === REFUSED) return this.refuse(field)
    if (read === DROPPED) this.notes.dropped++
    return read
  }

  /** `type.read(value)` with its notes apart: they count only once the reading is accepted. */
  try(type: Type, value: unknown): Reading {
    const { notes } = this
    this.notes = { live: [], dropped: 0 }
    const read = type.read(value, this)
    const reading = { ...this.notes, value: read }
    this.notes = notes
    return reading
  }

  /** What `read()` made of `value` for `type`, asked once: a value that several types read would be read twice as often
   *  with each level. */
  once(type: Type, value: unknown, read: () => Reading): unknown {
    const readings = getOrCreate(this.readings, type, () => new Map<unknown, Reading>())
    const reading = getOrCreate(readings, value, read)
    if (reading.value === REFUSED) return this.refuse(value, type)
    for (const live of reading.live) this.notes.live.push(live)
    this.notes.dropped += reading.dropped
    return reading.value
  }

  /** Without `expected`, there should be no value. */
  refuse(value: unknown, expected?: Type): typeof REFUSED {
    this.path.length = 0
    this.refused = { value, expected }
    return REFUSED
  }

  /** What was refused is at `key`. */
  refuseAt(key: PropertyKey): typeof REFUSED {
    this.path.push(key)
    return REFUSED
  }

  /** The same for a key that the page chose: it can hold a secret, as a value can. */
  refuseAtSentKey(key: string): typeof REFUSED {
    if (isProduction()) return this.refuseAt('(a key)')
    return this.refuseAt(key)
  }

  getIssue(): Issue {
    return { message: this.getMessage(), path: this.path.toReversed() }
  }

  private getMessage(): string {
    const got = getTypeName(this.refused?.value)
    const expected = this.refused?.expected?.name
    if (expected === undefined) return `Unexpected \`${got}\``
    if (expected === got) return `Expected \`${expected}\` with other fields`
    return `Expected \`${expected}\`, got \`${got}\``
  }
}
