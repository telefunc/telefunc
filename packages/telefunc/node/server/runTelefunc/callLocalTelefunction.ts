export { callLocalTelefunction }

import { formatTelefuncId, type TelefuncId } from '../../../shared/TelefuncId.js'
import type { LocalTelefunctionCall } from '../../../shared/clientState.js'
import { assertUsage } from '../../../utils/assert.js'
import { isPlainObject } from '../../../utils/isPlainObject.js'
import { noop } from '../../../utils/noop.js'
import { setCloseHandlers, type CloseHandler } from '../../../client/close.js'
import { abortOnSignal, makeAbortError } from '../../../client/remoteTelefunctionCall/errors.js'
import { ServerChannel, hasServerChannel } from '../../../wire-protocol/channel/server/ServerChannel.js'
import { getRawContext, restoreContext } from '../context/context.js'
import { assertTelefunctionResult } from './executeTelefunction.js'
import type { Telefunctions } from './valueCatalog.js'

type RunInContext = <T>(fn: () => T) => T

function callLocalTelefunction(
  telefunctions: Telefunctions,
  { telefunctionName, args, headers, controller, externalSignal }: LocalTelefunctionCall,
): Promise<unknown> {
  assertUsage(
    !headers,
    'Cannot send HTTP `headers` on an in-process server call. Pass a full `url` or custom `fetch` when HTTP headers are needed.',
  )
  const telefunction = Object.hasOwn(telefunctions, telefunctionName) ? telefunctions[telefunctionName] : undefined
  assertUsage(
    typeof telefunction === 'function',
    `No in-process telefunction named "${telefunctionName}" was provided to \`new Telefunc()\`.`,
  )
  const id = { telefunctionName, telefuncFilePath: '' }
  const context = getRawContext()
  const runInContext: RunInContext = context ? (fn) => restoreContext(context, fn) : (fn) => fn()
  const signal = externalSignal ? AbortSignal.any([externalSignal, controller.signal]) : controller.signal
  if (signal.aborted) return Promise.reject(makeAbortError(undefined, id))
  return run(telefunction)

  async function run(telefunction: Function): Promise<unknown> {
    const returned: unknown = telefunction(...args)
    assertTelefunctionResult(returned, id)
    const value: unknown = await waitForResult(returned, signal, id)
    assertNoServerChannel(value, id)
    if (typeof ReadableStream === 'function' && value instanceof ReadableStream) return value
    const iterable = value as AsyncIterable<unknown> | null | undefined
    if (typeof iterable?.[Symbol.asyncIterator] !== 'function') return value
    return wrapAsyncIterable(iterable, signal, runInContext, id)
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

function wrapAsyncIterable(
  source: AsyncIterable<unknown>,
  signal: AbortSignal,
  runInContext: RunInContext,
  id: TelefuncId,
): AsyncGenerator<unknown> {
  let iterator: AsyncIterator<unknown> | undefined
  let closed = false
  let closing: Promise<unknown> | undefined
  const closeSource = async () => {
    if (!closed) {
      closed = true
      // An unread iterable has no iterator to close; an unread generator may hold resources.
      const unread = source as Partial<AsyncIterator<unknown>>
      const target = iterator ?? (typeof unread.next === 'function' ? unread : undefined)
      closing = (async () => runInContext(() => target?.return?.()))()
    }
    await closing
  }
  const generator = (async function* () {
    const clear = abortOnSignal(
      signal,
      () => {
        void closeSource().catch(noop)
      },
      id,
    )
    try {
      if (signal.aborted) throw makeAbortError(undefined, id)
      if (closed) return
      const acquired = runInContext(() => source[Symbol.asyncIterator]())
      if (closed || signal.aborted) {
        await runInContext(() => acquired.return?.())
        if (signal.aborted) throw makeAbortError(undefined, id)
        return
      }
      iterator = acquired
      while (true) {
        if (signal.aborted) throw makeAbortError(undefined, id)
        const next = await waitForResult(
          runInContext(() => acquired.next()),
          signal,
          id,
        )
        if (next.done) {
          closed = true
          return next.value
        }
        yield next.value
      }
    } finally {
      clear()
      if (!signal.aborted) await closeSource()
    }
  })()
  const closeGenerator = async () => {
    await Promise.all([closeSource(), generator.return(undefined)])
  }
  setCloseHandlers(generator, new WeakMap<object, CloseHandler>([[generator, closeGenerator]]))
  return generator
}
