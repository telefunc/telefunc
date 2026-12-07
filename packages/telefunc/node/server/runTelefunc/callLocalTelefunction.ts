export { callLocalTelefunction }

import { formatTelefuncId, type TelefuncId } from '../../../shared/TelefuncId.js'
import type { LocalTelefunctionCall } from '../../../shared/clientState.js'
import { assertUsage } from '../../../utils/assert.js'
import { isPlainObject } from '../../../utils/isPlainObject.js'
import { noop } from '../../../utils/noop.js'
import { getGcRegistry } from '../../../utils/GcRegistry.js'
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
  const runInContext: RunInContext = (fn) => restoreContext(context, fn)
  const signal = externalSignal ? AbortSignal.any([externalSignal, controller.signal]) : controller.signal
  if (signal.aborted) return Promise.reject(makeAbortError(undefined, id))
  let returned: unknown
  try {
    returned = telefunction(...args)
    assertTelefunctionResult(returned, id)
  } catch (err) {
    return Promise.reject(err)
  }
  return waitForResult(resolveLocalResult(returned, signal, runInContext, id), signal, id)
}

// Top-level so that the pending result, which may outlive an aborted call, doesn't keep the call's arguments alive.
async function resolveLocalResult(
  returned: unknown,
  signal: AbortSignal,
  runInContext: RunInContext,
  id: TelefuncId,
): Promise<unknown> {
  const value: unknown = await returned
  assertNoServerChannel(value, id)
  if (typeof ReadableStream === 'function' && value instanceof ReadableStream) {
    if (signal.aborted && !value.locked) void value.cancel().catch(noop)
    return value
  }
  const iterable = value as AsyncIterable<unknown> | null | undefined
  if (typeof iterable?.[Symbol.asyncIterator] !== 'function') return value
  return wrapAsyncIterable(iterable, signal, runInContext, id)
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

// Holds no reference to the wrapping generator, so the abort and GC callbacks that close over it let it be collected.
type DirectIterableState = {
  iterator: AsyncIterator<unknown> | undefined
  closed: boolean
  closing: Promise<unknown> | undefined
  clearAbort: () => void
  forgetGc: () => void
}

function wrapAsyncIterable(
  source: AsyncIterable<unknown>,
  signal: AbortSignal,
  runInContext: RunInContext,
  id: TelefuncId,
): AsyncGenerator<unknown> {
  // An iterator (an async generator, `events.on()`) may already hold resources; an iterable subscribes on first read.
  const unread = source as AsyncIterable<unknown> & Partial<AsyncIterator<unknown>>
  const unreadIterator =
    typeof unread.next === 'function' && typeof unread.return === 'function'
      ? (unread as AsyncIterator<unknown>)
      : undefined
  const state: DirectIterableState = {
    iterator: unreadIterator,
    closed: false,
    closing: undefined,
    clearAbort: noop,
    forgetGc: noop,
  }
  const generator = read()
  // Like a wire generator's return(), return() and throw() release the source first, allowing cooperative sources such as `events.on()` to settle a pending read.
  const origReturn = generator.return.bind(generator)
  const origThrow = generator.throw.bind(generator)
  generator.return = (...args: Parameters<typeof origReturn>) => endAfterClosing(() => origReturn(...args))
  generator.throw = (...args: Parameters<typeof origThrow>) => endAfterClosing(() => origThrow(...args))
  setCloseHandlers(
    generator,
    new WeakMap<object, CloseHandler>([[generator, () => closeDirectIterable(state, runInContext)]]),
  )
  if (unreadIterator) attachDirectLifecycle(generator, state, signal, runInContext, id)
  return generator

  async function endAfterClosing<T>(end: () => Promise<T>): Promise<T> {
    const closedSource = closeDirectIterable(state, runInContext)
    try {
      return await end()
    } finally {
      await closedSource
    }
  }

  async function* read() {
    try {
      if (signal.aborted) throw makeAbortError(undefined, id)
      if (state.closed) return
      // A cursor's own next() may not follow the iterator protocol (Level's returns an entry or undefined).
      const iterator = runInContext(() => source[Symbol.asyncIterator]())
      if (state.closed || signal.aborted) {
        await runInContext(() => iterator.return?.())
        if (signal.aborted) throw makeAbortError(undefined, id)
        return
      }
      state.iterator = iterator
      if (!unreadIterator) attachDirectLifecycle(generator, state, signal, runInContext, id)
      while (true) {
        if (signal.aborted) throw makeAbortError(undefined, id)
        if (state.closed) return
        const next = await waitForResult(
          runInContext(() => iterator.next()),
          signal,
          id,
        )
        if (signal.aborted) throw makeAbortError(undefined, id)
        if (next.done) {
          state.closed = true
          state.iterator = undefined
          releaseDirectLifecycle(state)
          return next.value
        }
        yield next.value
      }
    } finally {
      // An aborted source may never settle its pending read, so the abort error doesn't wait for its return().
      const closed = closeDirectIterable(state, runInContext)
      if (signal.aborted) closed.catch(noop)
      else await closed
    }
  }
}

// Closes the source when the call is aborted or `target` is collected unread or half read.
function attachDirectLifecycle(
  target: object,
  state: DirectIterableState,
  signal: AbortSignal,
  runInContext: RunInContext,
  id: TelefuncId,
): void {
  if (state.closed) return
  state.forgetGc = getGcRegistry().register(target, () => {
    void closeDirectIterable(state, runInContext).catch(noop)
  })
  // Last: an already aborted signal closes at once, which also forgets the GC entry.
  state.clearAbort = abortOnSignal(
    signal,
    () => {
      void closeDirectIterable(state, runInContext).catch(noop)
    },
    id,
  )
}

function releaseDirectLifecycle(state: DirectIterableState): void {
  state.forgetGc()
  state.forgetGc = noop
  state.clearAbort()
  state.clearAbort = noop
}

async function closeDirectIterable(state: DirectIterableState, runInContext: RunInContext): Promise<void> {
  releaseDirectLifecycle(state)
  if (!state.closed) {
    state.closed = true
    const iterator = state.iterator
    state.iterator = undefined
    state.closing = iterator ? (async () => runInContext(() => iterator.return?.()))() : undefined
  }
  await state.closing
}
