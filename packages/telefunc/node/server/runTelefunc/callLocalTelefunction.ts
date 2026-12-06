export { callLocalTelefunction }

import { formatTelefuncId, type TelefuncId } from '../../../shared/TelefuncId.js'
import { hasServerChannel, type LocalTelefunctionCall } from '../../../shared/localTelefunctions.js'
import { assertUsage } from '../../../utils/assert.js'
import { isPlainObject } from '../../../utils/isPlainObject.js'
import { noop } from '../../../utils/noop.js'
import { setAbortController } from '../../../client/abort.js'
import { setCloseHandlers, type CloseHandler } from '../../../client/close.js'
import { addAsyncGeneratorInterface } from '../../../client/remoteTelefunctionCall/asyncGeneratorInterface.js'
import { abortOnSignal, makeAbortError } from '../../../client/remoteTelefunctionCall/errors.js'
import { ServerChannel } from '../../../wire-protocol/channel/server/ServerChannel.js'
import { getRawContext, restoreContext } from '../context/context.js'
import { assertTelefunctionResult } from './executeTelefunction.js'
import type { Telefunctions } from './valueCatalog.js'

type RunInContext = <T>(fn: () => T) => T

function callLocalTelefunction(
  telefunctions: Telefunctions,
  { telefunctionName, telefuncFilePath, args, headers, controller, externalSignal }: LocalTelefunctionCall,
): Promise<unknown> {
  assertUsage(
    !headers || Object.keys(headers).length === 0,
    'Cannot send HTTP `headers` on an in-process server call. Pass a full `url` or custom `fetch` when HTTP headers are needed.',
  )
  const telefunction = Object.hasOwn(telefunctions, telefunctionName) ? telefunctions[telefunctionName] : undefined
  assertUsage(
    typeof telefunction === 'function',
    `No in-process telefunction named "${telefunctionName}" was provided to \`new Telefunc()\`.`,
  )
  const id = { telefunctionName, telefuncFilePath }
  const context = getRawContext()
  const runInContext: RunInContext = context ? (fn) => restoreContext(context, fn) : (fn) => fn()
  const signal = externalSignal ? AbortSignal.any([externalSignal, controller.signal]) : controller.signal
  const result = run(telefunction)
  setAbortController(result, controller)
  addAsyncGeneratorInterface(result, controller)
  return result

  async function run(telefunction: Function): Promise<unknown> {
    if (signal.aborted) throw makeAbortError(undefined, id)
    const returned: unknown = telefunction(...args)
    assertTelefunctionResult(returned, id)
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
    ServerChannel.isServerChannel(value) || (hasServerChannel() && containsServerChannel(value, new WeakSet()))
  assertUsage(
    !found,
    `Telefunction ${formatTelefuncId(id)} returned a Channel from an in-process \`new Telefunc({ client })\` call. Call channels from the browser or through a full \`url\` or custom \`fetch\`.`,
  )
}

function containsServerChannel(value: unknown, seen: WeakSet<object>): boolean {
  if (typeof value !== 'object' || value === null) return false
  if (ServerChannel.isServerChannel(value)) return true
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
