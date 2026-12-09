export { callDirect }

import { formatTelefuncId } from '../../../shared/TelefuncId.js'
import type { AbortError } from '../../../shared/Abort.js'
import type { Call } from '../../../client/remoteTelefunctionCall.js'
import type { CallAbort } from '../../../client/remoteTelefunctionCall/CallAbort.js'
import { setAbortController } from '../../../client/abort.js'
import { setCloseHandlers, type CloseHandler } from '../../../client/close.js'
import { assertUsage } from '../../../utils/assert.js'
import { createDeferred } from '../../../utils/createDeferred.js'
import { createStopRace } from '../../../utils/createStopRace.js'
import { GcRegistry, getGcRegistry } from '../../../utils/GcRegistry.js'
import { isAsyncGenerator } from '../../../utils/isAsyncGenerator.js'
import { isCloudflareWorkers } from '../../../utils/isCloudflareWorkers.js'
import { isObjectOrFunction } from '../../../utils/isObjectOrFunction.js'
import { isPlainObject } from '../../../utils/isPlainObject.js'
import { isPromise } from '../../../utils/isPromise.js'
import { wrapProxy } from '../../../utils/wrapProxy.js'
import { ServerChannel } from '../../../wire-protocol/channel/server/ServerChannel.js'
import { createSourceGenerator } from '../../../wire-protocol/values/createSourceGenerator.js'
import { ownValue } from '../../../wire-protocol/values/ownValue.js'
import { getRawContext, restoreContext, type Context } from '../context/context.js'
import { assertTelefunctionResult } from './executeTelefunction.js'
import type { Telefunctions } from './telefunctions.js'

/** What owns the generators, streams and promises a direct call returns. */
type DirectCall = {
  abort: CallAbort
  gcRegistry: GcRegistry
  context: Context | null
  closeHandlers: WeakMap<object, CloseHandler>
}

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
  // As over HTTP: a Worker can't clean up a request's values in another request.
  const gcRegistry = isCloudflareWorkers() ? new GcRegistry() : getGcRegistry()
  const call: DirectCall = { abort, gcRegistry, context, closeHandlers: new WeakMap() }
  const ret = ownLiveValues(value, call, new WeakSet())
  // As over HTTP, `close()` and `abort()` take what the call returned.
  if (isObjectOrFunction(ret) && Object.isExtensible(ret)) {
    setAbortController(ret, abort.controller)
    setCloseHandlers(ret, call.closeHandlers)
  }
  return ret
}

/** `value` with each generator, stream and promise in it, in plain objects and arrays too, read as over HTTP. A container
 *  is copied only if something in it is. */
function ownLiveValues(value: unknown, call: DirectCall, seen: WeakSet<object>): unknown {
  assertUsage(
    !ServerChannel.isServerChannel(value),
    `The telefunction ${formatTelefuncId(call.abort.id)} returned a channel, which a call in the server's own process can't open: call it over HTTP, with a full \`url\` or a custom \`fetch\` passed to \`createClient()\`.`,
  )
  if (isAsyncGenerator(value)) return ownGenerator(value, call)
  if (value instanceof ReadableStream) return ownStream(value, call)
  if (isPromise(value)) return ownPromise(value, call)
  if (!(isPlainObject(value) || Array.isArray(value)) || seen.has(value)) return value
  seen.add(value)
  let copy: Record<string, unknown> | null = null
  for (const [key, item] of Object.entries(value)) {
    const owned = ownLiveValues(item, call, seen)
    if (owned === item) continue
    copy ??= (Array.isArray(value) ? [...value] : { ...value }) as Record<string, unknown>
    copy[key] = owned
  }
  return copy ?? value
}

function ownGenerator(source: AsyncGenerator<unknown>, call: DirectCall): object {
  const reading = readInContext(
    () => source.next(),
    () => source.return(undefined),
    call.context,
  )
  const generator = createSourceGenerator({ next: reading.next, cancel: reading.close })
  const wrapper = wrapProxy(generator.value)
  const { close, onEnd } = generator
  ownValue(wrapper, { close, abort: reading.abort, onEnd }, call)
  call.closeHandlers.set(wrapper, close)
  return wrapper
}

function ownStream(source: ReadableStream<unknown>, call: DirectCall): object {
  const reader = source.getReader()
  const reading = readInContext(
    () => reader.read(),
    () => reader.cancel(),
    call.context,
  )
  let ended = false
  let onEndCallback: (() => void) | undefined
  const end = () => {
    if (ended) return
    ended = true
    onEndCallback?.()
  }
  const onEnd = (callback: () => void) => {
    if (ended) callback()
    else onEndCallback = callback
  }
  const close = () => {
    reading.close()
    end()
  }
  const abort = (abortError: AbortError) => {
    reading.abort(abortError)
    end()
  }
  const stream = new ReadableStream(
    {
      async pull(controller) {
        try {
          const { done, value } = await reading.next()
          if (!done) return controller.enqueue(value)
          controller.close()
        } catch (error) {
          controller.error(error)
        }
        end()
      },
      cancel: close,
    },
    { highWaterMark: 0 },
  )
  // The GC registry keeps `close`, which keeps `source` alone.
  ownValue(stream, { close, abort, onEnd }, call)
  call.closeHandlers.set(stream, close)
  return stream
}

/** Settles as `source` does, or fails once `close()` ends it or the call aborts. */
function ownPromise(source: Promise<unknown>, call: DirectCall): Promise<unknown> {
  const { promise, resolve, reject } = createDeferred<unknown>()
  source.then(resolve, reject)
  const forgetAbort = call.abort.onAbort(reject)
  // Settled, it has nothing left to abort; this also handles a rejection the caller never awaits.
  promise.then(forgetAbort, forgetAbort)
  call.closeHandlers.set(promise, () => reject(new Error('Stream ended before promise resolved')))
  return promise
}

/** Reads a source in the caller's context till `close()` ends it or `abort()` fails it, either of which settles a read
 *  in progress at once and cancels the source. */
function readInContext(
  read: () => Promise<IteratorResult<unknown>>,
  cancel: () => Promise<unknown>,
  context: Context | null,
) {
  const inContext = <T>(fn: () => T): T => restoreContext(context, fn)
  const stopped = createDeferred<IteratorResult<unknown>>()
  const raceStopped = createStopRace(stopped.promise)
  const cancelSource = () => void inContext(cancel).catch(() => {})
  return {
    next: () => raceStopped(inContext(read)),
    close() {
      stopped.resolve({ done: true, value: undefined })
      cancelSource()
    },
    abort(abortError: AbortError) {
      stopped.reject(abortError)
      cancelSource()
    },
  }
}
