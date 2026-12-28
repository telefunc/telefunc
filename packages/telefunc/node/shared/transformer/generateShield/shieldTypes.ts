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
    parameters: __telefunc_Type<__telefunc_Signatures<T>['parameters']>
    result: __telefunc_Type<Awaited<__telefunc_Signatures<T>['result']>>
    // What a function that is passed as `T` may answer
    answer: __telefunc_Type<__telefunc_Signatures<T>['answer']>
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

  /** All overloads of a function: the last 8 if it has more, and with fewer, TypeScript infers the first one repeatedly.
   *  Inferring replaces the function's type parameters with their constraints. */
  type __telefunc_Signatures<T> = T extends {
    (...args: infer P1 extends readonly unknown[]): infer R1
    (...args: infer P2 extends readonly unknown[]): infer R2
    (...args: infer P3 extends readonly unknown[]): infer R3
    (...args: infer P4 extends readonly unknown[]): infer R4
    (...args: infer P5 extends readonly unknown[]): infer R5
    (...args: infer P6 extends readonly unknown[]): infer R6
    (...args: infer P7 extends readonly unknown[]): infer R7
    (...args: infer P8 extends readonly unknown[]): infer R8
  }
    ? {
        parameters: P1 | P2 | P3 | P4 | P5 | P6 | P7 | P8
        result: R1 | R2 | R3 | R4 | R5 | R6 | R7 | R8
        answer:
          | __telefunc_Answer<R1>
          | __telefunc_Answer<R2>
          | __telefunc_Answer<R3>
          | __telefunc_Answer<R4>
          | __telefunc_Answer<R5>
          | __telefunc_Answer<R6>
          | __telefunc_Answer<R7>
          | __telefunc_Answer<R8>
      }
    : never

  /** `unknown` for `void`: TypeScript lets a function that returns a value be passed as `() => void`. */
  type __telefunc_Answer<Result> = [Result, void] extends [void, Result] ? unknown : Awaited<Result>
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
