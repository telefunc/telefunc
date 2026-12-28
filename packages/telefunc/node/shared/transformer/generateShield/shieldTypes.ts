// The shield generator adds this file to the user's TypeScript project, to look up types in it.

// Without `Map` and `Set` in the user's `lib`, they would be unknown types
/// <reference lib="es2015.collection" preserve="true" />

import type { TELEFUNC_SHIELDS } from './shieldKey.js'

/** Extensions augment this via `declare global { namespace Telefunc { interface ShieldTypeMap { foo: Foo } } }`. */
declare global {
  namespace Telefunc {
    interface ShieldTypeMap {}
  }

  /** What the shield generator reads of a type. TypeScript resolves each member only when it's read. */
  type __telefunc_Type<T> = {
    type: T
    // Inferring the parameters and the result replaces the function's type parameters with their constraints
    parameters: T extends (...args: infer Parameters extends readonly unknown[]) => unknown
      ? __telefunc_Type<Parameters>
      : never
    result: T extends (...args: infer _ extends readonly unknown[]) => infer Result
      ? __telefunc_Type<__telefunc_Result<Result>>
      : never
    inside: { [Key in keyof T]-?: __telefunc_Type<T[Key]> }
    // What iterating a list, a `Map` or a `Set` gives
    entries: T extends readonly (infer Element)[]
      ? __telefunc_Type<Element>
      : T extends ReadonlyMap<infer Key, infer Value>
        ? __telefunc_Type<[Key, Value]>
        : T extends ReadonlySet<infer Element>
          ? __telefunc_Type<Element>
          : __telefunc_Type<unknown>
    // One `__telefunc_Type` for each object of a union: none for `any`, which can be anything
    shapes: unknown extends T ? never : T extends object ? __telefunc_Type<T> : never
  }

  /** `unknown` for `void`: TypeScript lets a function that returns a value be passed as `() => void`. */
  type __telefunc_Result<Result> = [Result, void] extends [void, Result] ? unknown : Awaited<Result>
}

/** The types that have a validator, `shield.type.<name>`. All other types are validated by their structure. */
export type NamedTypes = Telefunc.ShieldTypeMap & {
  date: Date
  regExp: RegExp
  uint8Array: Uint8Array
  file: File
  blob: Blob
  readableStream: ReadableStream
  function: Function
  array: readonly any[]
  map: ReadonlyMap<any, any>
  set: ReadonlySet<any>
}

/** For looking up the name that TypeScript gives to the key. */
export type ShieldsMarker = { [TELEFUNC_SHIELDS]: never }
