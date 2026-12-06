export { callLocalTelefunction }

import type { TelefuncId } from '../../shared/TelefuncId.js'
import { noop } from '../../utils/noop.js'
import { setAbortController } from '../abort.js'
import { addAsyncGeneratorInterface } from './asyncGeneratorInterface.js'
import { abortOnSignal, makeAbortError } from './errors.js'

function callLocalTelefunction(
  fn: Function,
  args: unknown[],
  controller: AbortController,
  externalSignal: AbortSignal | undefined,
  id: TelefuncId,
): Promise<unknown> {
  const signal = externalSignal ? AbortSignal.any([externalSignal, controller.signal]) : controller.signal
  const result = run()
  setAbortController(result, controller)
  addAsyncGeneratorInterface(result, controller)
  return result

  async function run(): Promise<unknown> {
    if (signal.aborted) throw makeAbortError(undefined, id)
    const value: unknown = await waitForResult(fn(...args), signal, id)
    const iterable = value as AsyncIterable<unknown> | null | undefined
    if (typeof iterable?.[Symbol.asyncIterator] === 'function') return iterate(iterable, signal, id)
    return value
  }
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

async function* iterate(source: AsyncIterable<unknown>, signal: AbortSignal, id: TelefuncId): AsyncGenerator<unknown> {
  const iterator = source[Symbol.asyncIterator]()
  let done = false
  let closing: Promise<IteratorResult<unknown> | undefined> | undefined
  const close = () => {
    if (!done) closing ??= (async () => iterator.return?.())()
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
      const next = await waitForResult(iterator.next(), signal, id)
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
