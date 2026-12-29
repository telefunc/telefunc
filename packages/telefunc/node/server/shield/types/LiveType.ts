export { LiveType }

import type { Check } from './Check.js'
import { Mismatch } from './Mismatch.js'
import type { Type } from './Type.js'

/** The type of a live value: a function, or an object such as a channel. The page sends more for it later on. */
class LiveType implements Type {
  readonly name: string

  constructor(
    private readonly value: Type,
    /** The type of what the page sends then: the `args` of a function, its `return`, a channel's `data`, ... */
    readonly getLater: (name: string) => Type | undefined,
  ) {
    this.name = value.name
  }

  fits(value: unknown): boolean {
    return this.value.fits(value)
  }

  check(value: unknown, check: Check): Mismatch | undefined {
    // A page can write an object that looks like one.
    if (!check.live.has(value)) return new Mismatch(value, this)
    return this.value.check(value, check)
  }

  getParts(): [] {
    return []
  }
}
