export { callDirect }

import { formatTelefuncId } from '../../../shared/TelefuncId.js'
import type { AbortError } from '../../../shared/Abort.js'
import { ShieldValidationError } from '../../../shared/ShieldValidationError.js'
import type { Call } from '../../../client/remoteTelefunctionCall.js'
import type { CallAbort } from '../../../client/remoteTelefunctionCall/CallAbort.js'
import { setAbortController } from '../../../client/abort.js'
import { setCloseHandlers, type CloseHandler } from '../../../client/close.js'
import { addAsyncGeneratorMethods } from '../../../utils/addAsyncGeneratorMethods.js'
import { assertUsage } from '../../../utils/assert.js'
import { createDeferred } from '../../../utils/createDeferred.js'
import { createStopRace } from '../../../utils/createStopRace.js'
import { type GcRegistry, getRequestGcRegistry } from '../../../utils/GcRegistry.js'
import { isAsyncGenerator, isPendingCall } from '../../../utils/isAsyncGenerator.js'
import { isObjectOrFunction } from '../../../utils/isObjectOrFunction.js'
import { isPlainObject } from '../../../utils/isPlainObject.js'
import { isPromise } from '../../../utils/isPromise.js'
import { wrapProxy } from '../../../utils/wrapProxy.js'
import { ServerChannel } from '../../../wire-protocol/channel/server/ServerChannel.js'
import { ServerBroadcast } from '../../../wire-protocol/channel/server/ServerBroadcast.js'
import { createSourceGenerator } from '../../../wire-protocol/values/createSourceGenerator.js'
import { ownValue } from '../../../wire-protocol/values/ownValue.js'
import { getRawContext, restoreContext, type Context } from '../context/context.js'
import { shieldWrappers } from '../shield.js'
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
  const wrapper = shieldWrappers.get(telefunction)
  let result: unknown
  if (wrapper) {
    const parsedOrPromise = restoreContext(context, () => wrapper.parse(args))
    const parsed = isPromise(parsedOrPromise) ? await parsedOrPromise : parsedOrPromise
    if (typeof parsed === 'string') throw new ShieldValidationError(parsed)
    result = restoreContext(context, () => wrapper.handler.apply(null, parsed))
  } else {
    result = telefunction(...args)
  }
  assertTelefunctionResult(result, abort.id)
  const value = isAsyncGenerator(result) ? result : await result
  const call: DirectCall = { abort, gcRegistry: getRequestGcRegistry(), context, closeHandlers: new WeakMap() }
  const ret = ownLiveValues(value, call, new WeakMap())
  // As over HTTP, `close()` and `abort()` take what the call returned.
  if (isObjectOrFunction(ret) && Object.isExtensible(ret)) {
    setAbortController(ret, abort.controller)
    setCloseHandlers(ret, call.closeHandlers)
  }
  return ret
}

/** `value` with each generator, stream and promise in it, in plain objects and arrays too, read as over HTTP. A container
 *  is copied only if something in it is, and a value met twice is owned once. */
function ownLiveValues(value: unknown, call: DirectCall, owned: WeakMap<object, unknown>): unknown {
  assertUsage(
    !ServerChannel.isServerChannel(value) && !ServerBroadcast.isServerBroadcast(value),
    `The telefunction ${formatTelefuncId(call.abort.id)} returned a channel, which a call in the server's own process can't open: call it over HTTP, with a full \`url\` or a custom \`fetch\` passed to \`createClient()\`.`,
  )
  if (!isObjectOrFunction(value)) return value
  if (owned.has(value)) return owned.get(value)
  if (isAsyncGenerator(value)) return remember(value, ownGenerator(value, call), owned)
  if (value instanceof ReadableStream) return remember(value, ownStream(value, call), owned)
  if (isPromise(value)) return remember(value, ownPromise(value, call, owned), owned)
  if (!(isPlainObject(value) || Array.isArray(value))) return value
  // A container in a cycle reaches itself before its copy exists.
  owned.set(value, value)
  let copy: Record<string, unknown> | null = null
  for (const [key, item] of Object.entries(value)) {
    const ownedItem = ownLiveValues(item, call, owned)
    if (ownedItem === item) continue
    copy ??= remember(value, (Array.isArray(value) ? [...value] : { ...value }) as Record<string, unknown>, owned)
    copy[key] = ownedItem
  }
  return copy ?? value
}

function remember<T>(value: object, ownedValue: T, owned: WeakMap<object, unknown>): T {
  owned.set(value, ownedValue)
  return ownedValue
}

function ownGenerator(source: AsyncGenerator<unknown>, call: DirectCall): object {
  return ownReads(
    () => source.next(),
    () => source.return(undefined),
    call,
    (generator) => wrapProxy(generator),
  )
}

function ownStream(source: ReadableStream<unknown>, call: DirectCall): object {
  const reader = source.getReader()
  return ownReads(
    () => reader.read(),
    () => reader.cancel(),
    call,
    (generator) =>
      new ReadableStream(
        {
          async pull(controller) {
            try {
              const { done, value } = await generator.next()
              if (done) controller.close()
              else controller.enqueue(value)
            } catch (error) {
              controller.error(error)
            }
          },
          cancel: () => void generator.return(undefined),
        },
        { highWaterMark: 0 },
      ),
  )
}

/** The value, made by `toValue()` from a generator over `read()`, that the caller reads in its context till `close()`
 *  or the call's abort. */
function ownReads(
  read: () => Promise<IteratorResult<unknown>>,
  cancel: () => Promise<unknown>,
  call: DirectCall,
  toValue: (generator: AsyncGenerator<unknown>) => object,
): object {
  const reading = readInContext(read, cancel, call.context)
  const { value: generator, close, onEnd } = createSourceGenerator({ next: reading.next, cancel: reading.close })
  const value = toValue(generator)
  // The GC registry keeps `close`, which keeps the generator, not `value`.
  ownValue(value, { close, abort: reading.abort, onEnd }, call)
  call.closeHandlers.set(value, close)
  return value
}

/** Settles as `source` does, or fails once `close()` ends it or the call aborts. The pending call of a telefunction
 *  stays one: it resolves to the generator it resolves to, owned. */
function ownPromise(source: Promise<unknown>, call: DirectCall, owned: WeakMap<object, unknown>): Promise<unknown> {
  const { promise, resolve, reject } = createDeferred<unknown>()
  let isStopped = false
  const stop = (reason: unknown) => {
    isStopped = true
    reject(reason)
  }
  source.then((value) => {
    if (!isPendingCall(source) || !isAsyncGenerator(value)) return resolve(value)
    // Nothing can read a generator that comes after close() or the call's abort
    if (isStopped) return void value.return(undefined).catch(() => {})
    const generator = ownLiveValues(value, call, owned) as object
    call.closeHandlers.set(promise, call.closeHandlers.get(generator)!)
    resolve(generator)
  }, reject)
  const close = () => stop(new Error('Stream ended before promise resolved'))
  const forgetAbort = call.abort.onAbort(stop)
  // Settled, it has nothing left to abort; this also handles a rejection the caller never awaits.
  promise.then(forgetAbort, forgetAbort)
  const closeValue = isPendingCall(source) ? addAsyncGeneratorMethods(promise, { stop: close }) : close
  call.closeHandlers.set(promise, closeValue)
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
