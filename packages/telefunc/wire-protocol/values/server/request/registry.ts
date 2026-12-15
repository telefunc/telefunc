export { createRequestReviver, resolveDeferredRevivals, serverRequestTypes }
export type { DeferredRevival }

import { parse, type Reviver } from '@brillout/json-serializer/parse'
import { fileReviver } from './file.js'
import { blobReviver } from './blob.js'
import { functionReviver } from './function.js'
import { readableStreamReviver } from './readableStream.js'
import type { ServerReviverContext, ReviverType, TypeContract } from '../../types.js'
import type { AbortError } from '../../../../shared/Abort.js'
import { assertIsNotBrowser } from '../../../../utils/assertIsNotBrowser.js'
import { get } from '../../../../utils/get.js'
import { isObject } from '../../../../utils/isObject.js'
import { isPrototypeKey } from '../../../../utils/isPrototypeKey.js'
import { set } from '../../../../utils/set.js'
import { assertProtocol } from '../../../wire/protocolViolation.js'
assertIsNotBrowser()

/** File before Blob — File extends Blob, so must be checked first. */
const serverRequestTypes = [fileReviver, blobReviver, readableStreamReviver, functionReviver]

/** Captures a pending revival: prefix matched and metadata parsed, but `revive` is deferred
 *  until the telefunction's argument shields are known. `path` is the raw key sequence from
 *  brillout (generic `string[]`), e.g. `['args', '0', 'callback']`. */
type DeferredRevival = {
  type: ReviverType<TypeContract, ServerReviverContext>
  metadata: object
  path: readonly string[]
}

/** Brillout-shape reviver that defers `revive`. The same instance is returned to the parser
 *  as the placeholder AND collected into `deferreds` for later resolution. */
function createRequestReviver(extensionTypes: ReviverType<TypeContract, ServerReviverContext>[]): {
  reviver: Reviver
  deferreds: DeferredRevival[]
} {
  const deferreds: DeferredRevival[] = []
  const allTypes = [...serverRequestTypes, ...extensionTypes]
  const reviver: Reviver = (path, value) => {
    for (const type of allTypes) {
      if (!value.startsWith(type.prefix)) continue
      assertProtocol(path.length >= 2 && path[0] === 'args', `a value outside the call's arguments: ${path.join('.')}`)
      assertProtocol(!path.some(isPrototypeKey), `a value at a forbidden path: ${path.join('.')}`)
      // Parse metadata without this reviver so nested wire strings cannot re-enter and enqueue into `deferreds`.
      const metadata = parse(value.slice(type.prefix.length))
      assertProtocol(isObject(metadata), `${type.prefix} metadata is not an object`)
      const entry: DeferredRevival = { type, metadata, path }
      deferreds.push(entry)
      return { replacement: entry, resolved: true }
    }
    return undefined
  }
  return { reviver, deferreds }
}

/** Runs each deferred `revive` with a per-path ServerReviverContext, then writes the result
 *  back to its slot in `args`. `getContext` receives the raw key segments; it's the caller's job
 *  to translate them into whatever lookup key its shield metadata uses. */
function resolveDeferredRevivals(
  args: unknown[],
  deferreds: DeferredRevival[],
  getContext: (segments: string[]) => ServerReviverContext,
  handOut: (revived: {
    value: unknown
    close: () => Promise<void> | void
    abort: (abortError: AbortError) => void
  }) => unknown,
): void {
  for (const entry of deferreds) {
    assertProtocol(
      entry.path.length >= 2 && entry.path[0] === 'args',
      `deferred revival outside args tree: ${entry.path.join('.')}`,
    )
    const subPath = entry.path.slice(1)
    assertProtocol(get(args, subPath) === entry, `deferred revival slot mismatch: ${entry.path.join('.')}`)
    const revived = entry.type.revive(entry.metadata as never, getContext(subPath))
    set(args, subPath, handOut(revived))
  }
}
