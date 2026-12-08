export { callDirect }

import { formatTelefuncId } from '../../../shared/TelefuncId.js'
import type { Call } from '../../../client/remoteTelefunctionCall.js'
import type { CallAbort } from '../../../client/remoteTelefunctionCall/CallAbort.js'
import { setCloseHandlers } from '../../../client/close.js'
import { assertUsage } from '../../../utils/assert.js'
import { getGcRegistry } from '../../../utils/GcRegistry.js'
import { isAsyncGenerator } from '../../../utils/isAsyncGenerator.js'
import { wrapProxy } from '../../../utils/wrapProxy.js'
import { ServerChannel } from '../../../wire-protocol/channel/server/ServerChannel.js'
import { createSourceGenerator } from '../../../wire-protocol/values/createSourceGenerator.js'
import { ownValue } from '../../../wire-protocol/values/ownValue.js'
import { getRawContext, restoreContext, type Context } from '../context/context.js'
import { assertTelefunctionResult } from './executeTelefunction.js'
import type { Telefunctions } from './telefunctions.js'

/** The call of a client that `new Telefunc({ telefunctions, client })` bound: the telefunction runs in this process, in
 *  the caller's context, and the caller gets what it returns. */
function callDirect(telefunctions: Telefunctions, { id, args, abort }: Call): Promise<unknown> {
  const { telefunctionName } = id
  assertUsage(
    Object.hasOwn(telefunctions, telefunctionName),
    `The telefunction ${telefunctionName}() isn't in the \`telefunctions\` passed to \`new Telefunc({ telefunctions, client })\`.`,
  )
  return abort.race(runDirect(telefunctions[telefunctionName]!, args, abort, getRawContext()))
}

async function runDirect(
  telefunction: Telefunctions[string],
  args: unknown[],
  abort: CallAbort,
  context: Context | null,
): Promise<unknown> {
  const result = telefunction(...args)
  assertTelefunctionResult(result, abort.id)
  const value = isAsyncGenerator(result) ? result : await result
  assertUsage(
    !ServerChannel.isServerChannel(value),
    `The telefunction ${formatTelefuncId(abort.id)} returned a channel, which a call in the server's own process can't open: call it over HTTP, with a full \`url\` or a custom \`fetch\` passed to \`createClient()\`.`,
  )
  if (isAsyncGenerator(value)) return readInContext(value, abort, context)
  // An aborted call's caller never gets the stream.
  if (value instanceof ReadableStream && abort.signal.aborted) void value.cancel().catch(() => {})
  return value
}

/** Reads `source` in the caller's context: an async generator, like one over HTTP, that the app's `close()`, the call's
 *  abort and the GC end. */
function readInContext(source: AsyncGenerator<unknown>, abort: CallAbort, context: Context | null): object {
  const inContext = <T>(fn: () => T): T => restoreContext(context, fn)
  const generator = createSourceGenerator({
    next: () => abort.race(inContext(() => source.next())),
    cancel: () => void inContext(() => source.return(undefined)).catch(() => {}),
  })
  const wrapper = wrapProxy(generator.value)
  const { close, onEnd } = generator
  ownValue(wrapper, { close, abort: close, onEnd }, { abort, gcRegistry: getGcRegistry() })
  setCloseHandlers(wrapper, new WeakMap([[wrapper, close]]))
  return wrapper
}
