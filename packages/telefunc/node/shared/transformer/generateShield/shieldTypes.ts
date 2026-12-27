// The shield generator adds this file to the user's TypeScript project, to look up types in it.

// Without `Map` and `Set` in the user's `lib`, they would be unknown types
/// <reference lib="es2015.collection" preserve="true" />

import type { TELEFUNC_SHIELDS } from './shieldKey.js'

/** Extensions augment this via `declare global { namespace Telefunc { interface ShieldTypeMap { foo: Foo } } }`. */
declare global {
  namespace Telefunc {
    interface ShieldTypeMap {}
  }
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
