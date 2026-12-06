export { callLocalTelefunction }

import { formatTelefuncId, type TelefuncId } from '../../shared/TelefuncId.js'
import { getServerChannelCount, type RunInContext } from '../../shared/localTelefunctions.js'
import { assertUsage } from '../../utils/assert.js'
import { hasProp } from '../../utils/hasProp.js'
import { isPlainObject } from '../../utils/isPlainObject.js'
import { noop } from '../../utils/noop.js'
import { setAbortController } from '../abort.js'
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
    const value: unknown = await waitForResult(fn(...args), signal, id)
    assertNoServerChannel(value, id)
    if (typeof ReadableStream === 'function' && value instanceof ReadableStream) return value
    const iterable = value as AsyncIterable<unknown> | null | undefined
    if (typeof iterable?.[Symbol.asyncIterator] === 'function') return iterate(iterable, signal, runInContext, id)
    return value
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
  if (Array.isArray(value)) return value.some((item) => containsServerChannel(item, seen))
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
  if (isPlainObject(value)) {
    for (const item of Object.values(value)) {
      if (containsServerChannel(item, seen)) return true
    }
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
