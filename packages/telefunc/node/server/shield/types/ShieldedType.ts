export { ShieldedType }

import type { Check } from './Check.js'
import { Mismatch } from './Mismatch.js'
import type { Type } from './Type.js'

/** The type of a function, or of an object that a page can send to, such as a channel. */
class ShieldedType implements Type {
  readonly name: string

  constructor(
    private readonly value: Type,
    /** The type of what a page sends to it: the `args` of a function, its `return`, a channel's `data`, ... */
    readonly getShield: (name: string) => Type | undefined,
  ) {
    this.name = value.name
  }

  fits(value: unknown): boolean {
    return this.value.fits(value)
  }

  check(value: unknown, check: Check): Mismatch | undefined {
    // A page can write an object that looks like one.
    if (!check.shielded.has(value)) return new Mismatch(value, this)
    return this.value.check(value, check)
  }

  getParts(): [] {
    return []
  }
}
