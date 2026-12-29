export { CompoundType }
export type { Type, Part }

import type { Check } from './Check.js'

/** A type that the server checks values against. */
interface Type {
  /** What the log calls it */
  readonly name: string
  /** Whether `value` looks like this type from the outside: it tells the members of a union apart. */
  fits(value: unknown): boolean
  /** The value that the telefunction gets, or a `Refusal`. `value` itself never changes. */
  read(value: unknown, check: Check): unknown
  /** What's directly inside `value`, for example the fields of an object */
  getParts(value: unknown): readonly Part[]
}

/** A value and the type that it should be of */
type Part = [type: Type, value: unknown]

/** A type made of other types. As a type can contain itself, `define()` gives them when they're first needed. */
abstract class CompoundType<Inner> implements Type {
  abstract readonly name: string
  private defined: Inner | undefined

  constructor(private readonly define: () => Inner) {}

  /** The types that it's made of */
  get inner(): Inner {
    this.defined ??= this.define()
    return this.defined
  }

  abstract fits(value: unknown): boolean
  abstract read(value: unknown, check: Check): unknown
  abstract getParts(value: unknown): readonly Part[]
}
