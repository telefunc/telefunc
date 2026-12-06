export { callLocalTelefunction }

import { formatTelefuncId, type TelefuncId } from '../../shared/TelefuncId.js'
import { getServerChannelCount, type RunInContext } from '../../shared/localTelefunctions.js'
import { assertUsage } from '../../utils/assert.js'
import { hasProp } from '../../utils/hasProp.js'
import { isAsyncGenerator } from '../../utils/isAsyncGenerator.js'
import { isPlainObject } from '../../utils/isPlainObject.js'
import { isPromise } from '../../utils/isPromise.js'
import { noop } from '../../utils/noop.js'
import { setAbortController } from '../abort.js'
import { setCloseHandlers, type CloseHandler } from '../close.js'
import { addAsyncGeneratorInterface } from './asyncGeneratorInterface.js'
import { abortOnSignal, makeAbortError } from './errors.js'

const SERVER_CHANNEL_BRAND = Symbol.for('telefunc.ServerChannel')

function callLocalTelefunction(
  fn: Function,
  args: unknown[],
  controller: AbortController,
  externalSignal: AbortSignal | undefined,
  captureContext: () => RunInContext,
  id: TelefuncId,
): Promise<unknown> {
  const runInContext = captureContext()
  const signal = externalSignal ? AbortSignal.any([externalSignal, controller.signal]) : controller.signal
  const result = run()
  setAbortController(result, controller)
  addAsyncGeneratorInterface(result, controller)
  return result

  async function run(): Promise<unknown> {
    if (signal.aborted) throw makeAbortError(undefined, id)
    const returned: unknown = fn(...args)
    assertUsage(
      isPromise(returned) || isAsyncGenerator(returned),
      `The telefunction ${formatTelefuncId(id)} did not return a promise or async generator. A telefunction should always be defined as \`async function\` or \`async function*\`.`,
    )
    const value: unknown = await waitForResult(returned, signal, id)
    assertNoServerChannel(value, id)
    if (typeof ReadableStream === 'function' && value instanceof ReadableStream) return value
    const iterable = value as AsyncIterable<unknown> | null | undefined
    if (typeof iterable?.[Symbol.asyncIterator] !== 'function') return value
    const generator = iterate(iterable, signal, runInContext, id)
    setCloseHandlers(generator, new WeakMap<object, CloseHandler>([[generator, () => generator.return(undefined)]]))
    return generator
  }
}

function assertNoServerChannel(value: unknown, id: TelefuncId): void {
  const found =
    hasProp(value, SERVER_CHANNEL_BRAND) || (getServerChannelCount() > 0 && containsServerChannel(value, new WeakSet()))
  assertUsage(
    !found,
    `Telefunction ${formatTelefuncId(id)} returned a Channel from an in-process \`new Telefunc({ client })\` call. Call channels from the browser or through a full \`url\` or custom \`fetch\`.`,
  )
}

function containsServerChannel(value: unknown, seen: WeakSet<object>): boolean {
  if (typeof value !== 'object' || value === null) return false
  if (hasProp(value, SERVER_CHANNEL_BRAND)) return true
  if (seen.has(value)) return false
  seen.add(value)
  if (value instanceof Map) {
    for (const [k, v] of value) {
      if (containsServerChannel(k, seen) || containsServerChannel(v, seen)) return true
    }
    return false
  }
  if (value instanceof Set) {
    for (const item of value) {
      if (containsServerChannel(item, seen)) return true
    }
    return false
  }
  if (!Array.isArray(value) && !isPlainObject(value)) return false
  // A getter isn't run: it may do work or throw, and is the app's to call.
  for (const key of Object.keys(value)) {
    const property = Object.getOwnPropertyDescriptor(value, key)
    if (!property?.get && containsServerChannel(property?.value, seen)) return true
  }
  return false
}

async function waitForResult<T>(value: T | PromiseLike<T>, signal: AbortSignal, id: TelefuncId): Promise<T> {
  let clear = noop
  const aborted = new Promise<never>((_, reject) => {
    clear = abortOnSignal(signal, reject, id)
  })
  try {
    return await Promise.race([aborted, value])
  } finally {
    clear()
  }
}

async function* iterate(
  source: AsyncIterable<unknown>,
  signal: AbortSignal,
  runInContext: RunInContext,
  id: TelefuncId,
): AsyncGenerator<unknown> {
  const iterator = source[Symbol.asyncIterator]()
  let done = false
  let closing: Promise<IteratorResult<unknown> | undefined> | undefined
  const close = () => {
    if (!done) closing ??= (async () => runInContext(() => iterator.return?.()))()
    return closing
  }
  const clear = abortOnSignal(
    signal,
    () => {
      void close()?.catch(noop)
    },
    id,
  )
  try {
    while (true) {
      if (signal.aborted) throw makeAbortError(undefined, id)
      const next = await waitForResult(
        runInContext(() => iterator.next()),
        signal,
        id,
      )
      if (next.done) {
        done = true
        return next.value
      }
      yield next.value
    }
  } finally {
    clear()
    if (!signal.aborted) await close()
  }
}
