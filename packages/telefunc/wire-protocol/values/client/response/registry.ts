export { createStreamingReviver }

import type { Reviver } from '@brillout/json-serializer/parse'
import type { ClientReviverContext, ReviverType, TypeContract } from '../../types.js'
import { assert } from '../../../../utils/assert.js'
import { isObject } from '../../../../utils/isObject.js'

/** Creates a JSON-serializer reviver that delegates to type-specific plugins.
 *
 *  Duplicated references are deduplicated, mirroring createStreamingReplacer: the server emits
 *  one replacement string per value identity, so equal wire strings denote the same server-side
 *  value — the first occurrence revives (side effects run once), duplicates resolve to the
 *  already-revived object, and server-side `===` holds on the client too. */
function createStreamingReviver(
  context: ClientReviverContext,
  handOut: (revived: ReturnType<ReviverType['revive']> & { closeCall?: () => void }) => unknown,
  types: ReviverType<TypeContract, ClientReviverContext>[],
) {
  const revivedByWireString = new Map<string, unknown>()
  const reviver: Reviver = (_path, value, parser) => {
    if (revivedByWireString.has(value)) return { replacement: revivedByWireString.get(value) }
    for (const type of types) {
      if (value.startsWith(type.prefix)) {
        const metadata = parser(value.slice(type.prefix.length))
        assert(isObject(metadata))
        const revived = type.revive(metadata as never, context)
        // Duplicates resolve to the exact object the first occurrence handed out.
        const handedOut = handOut(revived)
        revivedByWireString.set(value, handedOut)
        return { replacement: handedOut }
      }
    }
    return undefined
  }
  return reviver
}
