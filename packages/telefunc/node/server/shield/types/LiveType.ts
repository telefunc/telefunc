export { LiveType }

import type { Check } from './Check.js'
import type { Type } from './Type.js'

/** A function, or an object such as a channel: the page sends more for it once the call is over. */
class LiveType implements Type {
  readonly name: string

  constructor(
    private readonly value: Type,
    /** The type of what the page sends later on: the `args` of a function, its `return`, a channel's `data`, ... */
    readonly getLater: (name: string) => Type | undefined,
  ) {
    this.name = value.name
  }

  fits(value: unknown): boolean {
    return this.value.fits(value)
  }

  read(value: unknown, check: Check): unknown {
    return this.value.read(value, check)
  }

  getParts(): [] {
    return []
  }
}
