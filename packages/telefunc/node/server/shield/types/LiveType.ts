export { LiveType }

import type { Type } from './Type.js'
import { REFUSED, type Walk } from './Walk.js'

/** A function, or an object such as a channel: the page sends more for it once the call is over. */
class LiveType implements Type {
  readonly name: string

  constructor(
    private readonly value: Type,
    /** The type of what the page sends later on: the `args` of a function, its `return`, the `data` of a channel, ... */
    readonly getLater: (name: string) => Type | undefined,
  ) {
    this.name = value.name
  }

  fits(value: unknown): boolean {
    return this.value.fits(value)
  }

  read(value: unknown, walk: Walk): unknown {
    const read = this.value.read(value, walk)
    if (read !== REFUSED) walk.noteLive(read, this)
    return read
  }

  inside(): readonly Type[] {
    return []
  }
}
