export type { TelefuncServerExtension }

import type {
  ReplacerType,
  ReviverType,
  TypeContract,
  ServerReplacerContext,
  ServerReviverContext,
} from '../../wire-protocol/values/types.js'

type TelefuncServerExtension = {
  name: string
  hooks?: {
    /** Called after the telefunction returns (before serialization), only when the request carries this extension's data. The return value replaces the result. */
    onTelefunctionResult?: (ctx: { result: unknown; data: Record<string, unknown> }) => unknown | Promise<unknown>
  }
  /** Custom replacer types for server→client serialization (appended after built-in types). */
  responseTypes?: ReplacerType<TypeContract, ServerReplacerContext>[]
  /** Custom reviver types for client→server deserialization (appended after built-in types). */
  requestTypes?: ReviverType<TypeContract, ServerReviverContext>[]
  /** Registers a check for each type in the package's `Telefunc.ShieldTypeMap`, also available as `shield.type[name]`. */
  shieldTypes?: Record<string, (input: unknown) => boolean>
}
