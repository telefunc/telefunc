export { CompoundType }
export type { Type }

import type { REFUSED, Walk } from './Walk.js'

/** A type that values are checked against. */
interface Type {
  /** What a refusal calls it */
  readonly name: string
  /** The value to go on with, or `REFUSED` after telling `walk` why. It never changes `value`. */
  read(value: unknown, walk: Walk): unknown | typeof REFUSED
  /** Whether `value` may be of this type, as far as it shows without looking inside: it tells the members of a union apart. */
  fits(value: unknown): boolean
  /** The types of what `value` holds at `key`: they lead to the functions and channels inside a value. */
  inside(value: object, key: string): readonly Type[]
}

/** A type made of other types. As a type can contain itself, `define()` gives them at the first check. */
abstract class CompoundType<Parts> implements Type {
  abstract readonly name: string
  private defined: Parts | undefined

  constructor(private readonly define: () => Parts) {}

  get parts(): Parts {
    this.defined ??= this.define()
    return this.defined
  }

  abstract read(value: unknown, walk: Walk): unknown
  abstract fits(value: unknown): boolean
  abstract inside(value: object, key: string): readonly Type[]
}
