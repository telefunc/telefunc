// Compiler.ts adds this file to the user's TypeScript program, to look up types in it.

// Without `Map` and `Set` in the user's `lib`, they would be unknown types
/// <reference lib="es2015.collection" preserve="true" />
/// <reference lib="es2015.iterable" preserve="true" />

import type { shield } from '../../../../server/shield.js'
import type { ClientChannel } from '../../../../../wire-protocol/channel/channel.js'
import type { BroadcastChannel } from '../../../../../wire-protocol/channel/server/ServerBroadcast.js'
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
  channel: ClientChannel<any, any>
  broadcast: BroadcastChannel<any>
  array: readonly any[]
  map: ReadonlyMap<any, any>
  set: ReadonlySet<any>
}

/** For looking up the name that TypeScript gives to the key */
export type ShieldsMarker = { [TELEFUNC_SHIELDS]: never }

export type Shield = typeof shield
