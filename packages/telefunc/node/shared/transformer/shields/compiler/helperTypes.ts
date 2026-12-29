// Compiler.ts adds this file to the user's TypeScript program, to look up types in it.

// Without `Map` and `Set` in the user's `lib`, they would be unknown types
/// <reference lib="es2015.collection" preserve="true" />
/// <reference lib="es2015.iterable" preserve="true" />

import type { shield } from '../../../../server/shield.js'
import type { TELEFUNC_SHIELDS } from './shieldKey.js'

/** Packages add their types: `declare global { namespace Telefunc { interface ShieldTypeMap { foo: Foo } } }` */
declare global {
  namespace Telefunc {
    interface ShieldTypeMap {}
  }
}

/** The types that the server knows by name. All others are checked by their structure. */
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

/** For looking up the name that TypeScript gives to the key */
export type ShieldsMarker = { [TELEFUNC_SHIELDS]: never }

export type Shield = typeof shield

/** Leads to a type inside `T`, see generics.ts. TypeScript resolves each member only once it's asked for. */
export type Inside<T> = {
  type: T
  keys: T extends object ? { [Key in keyof T]-?: Inside<T[Key]> } : never
  item: T extends Iterable<infer Item> ? Inside<Item> : never
  /** One `Inside` for each object of a union */
  members: T extends object ? Inside<T> : never
  args: Inside<Signatures<T>['args']>
  answer: Inside<Signatures<T>['answer']>
  result: Inside<Awaited<Signatures<T>['answer']>>
}

/** Inferring from a function replaces its type parameters with their constraints. These are its last 8 overloads: with
 *  fewer, TypeScript infers the first one repeatedly. */
type Signatures<T> = T extends {
  (...args: infer P1 extends readonly unknown[]): infer R1
  (...args: infer P2 extends readonly unknown[]): infer R2
  (...args: infer P3 extends readonly unknown[]): infer R3
  (...args: infer P4 extends readonly unknown[]): infer R4
  (...args: infer P5 extends readonly unknown[]): infer R5
  (...args: infer P6 extends readonly unknown[]): infer R6
  (...args: infer P7 extends readonly unknown[]): infer R7
  (...args: infer P8 extends readonly unknown[]): infer R8
}
  ? { args: P1 | P2 | P3 | P4 | P5 | P6 | P7 | P8; answer: R1 | R2 | R3 | R4 | R5 | R6 | R7 | R8 }
  : never
