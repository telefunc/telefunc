export { callDirect }

import { formatTelefuncId } from '../../../shared/TelefuncId.js'
import type { Call } from '../../../shared/clientState.js'
import type { CallAbort } from '../../../client/remoteTelefunctionCall/CallAbort.js'
import { setCloseHandlers } from '../../../client/close.js'
import { assertUsage } from '../../../utils/assert.js'
import { createDeferred } from '../../../utils/createDeferred.js'
import { getGcRegistry } from '../../../utils/GcRegistry.js'
import { noop } from '../../../utils/noop.js'
import { ServerChannel } from '../../../wire-protocol/channel/server/ServerChannel.js'
import { createSourceGenerator } from '../../../wire-protocol/values/createSourceGenerator.js'
import { ownValue } from '../../../wire-protocol/values/ownValue.js'
import { getRawContext, restoreContext, type Context } from '../context/context.js'
import { assertTelefunctionResult } from './executeTelefunction.js'
import type { Telefunctions } from './telefunctions.js'

const DONE: IteratorReturnResult<undefined> = { done: true, value: undefined }

/** A `createClient()` call that `new Telefunc({ client })` runs in this process, in the caller's context. */
function callDirect(telefunctions: Telefunctions, call: Call): Promise<unknown> {
  const { args, abort } = call
  const { telefunctionName } = call.id
  const telefunction = Object.hasOwn(telefunctions, telefunctionName) ? telefunctions[telefunctionName] : undefined
  assertUsage(
    typeof telefunction === 'function',
    `No in-process telefunction named "${telefunctionName}" was provided to \`new Telefunc()\`.`,
  )
  const context = getRawContext()
  let returned: unknown
  try {
    returned = telefunction(...args)
    assertTelefunctionResult(returned, abort.id)
  } catch (err) {
    returned = Promise.reject(err)
  }
  const settled = resolveDirectResult(returned, abort, context)
  return endDirectCall(settled, abort)
}

// Top-level so that the pending result, which may outlive an aborted call, doesn't keep the call's arguments alive.
async function resolveDirectResult(returned: unknown, abort: CallAbort, context: Context | null): Promise<unknown> {
  const value = await returned
  assertUsage(
    !ServerChannel.isServerChannel(value),
    `Telefunction ${formatTelefuncId(abort.id)} returned a Channel from an in-process \`new Telefunc({ client })\` call. Call channels from the browser or through a full \`url\` or custom \`fetch\`.`,
  )
  if (value instanceof ReadableStream) {
    if (abort.signal.aborted && !value.locked) void value.cancel().catch(noop)
    return value
  }
  if (!isAsyncIterable(value)) return value
  return iterateInContext(value, abort, context)
}

async function endDirectCall(settled: Promise<unknown>, abort: CallAbort): Promise<unknown> {
  try {
    return await abort.race(settled)
  } finally {
    abort.release()
  }
}

function iterateInContext(source: AsyncIterable<unknown>, abort: CallAbort, context: Context | null) {
  const inContext = <T>(fn: () => T): T => restoreContext(context, fn)
  // The generator keeps the caller's signal linked while it's open.
  const release = abort.hold()
  // An iterator (an async generator, `events.on()`) may already hold resources; an iterable subscribes on first read.
  let iterator: AsyncIterator<unknown> | undefined = isAsyncIterator(source) ? source : undefined
  let closed = false
  // Set while a read is pending: closing ends that read, as the source's return() waits for it.
  let endRead: (() => void) | undefined
  const readNext = async () => {
    const reading = (iterator ??= inContext(() => source[Symbol.asyncIterator]()))
    const ended = createDeferred<typeof DONE>()
    endRead = () => ended.resolve(DONE)
    try {
      return await Promise.race([ended.promise, inContext(() => reading.next())])
    } finally {
      endRead = undefined
    }
  }
  // No closure here may keep `value`: the GC registry holds `close`.
  const { value, close, onEnd } = createSourceGenerator({
    async next() {
      const next = closed || abort.signal.aborted ? DONE : await abort.race(readNext())
      // A read its call's abort ended rejects, like a read over HTTP.
      if (abort.signal.aborted) return abort.rejectCall()
      return closed ? DONE : next
    },
    async cancel() {
      closed = true
      release()
      const pendingRead = endRead
      pendingRead?.()
      const returned = Promise.resolve(inContext(() => iterator?.return?.()))
      // An aborted source or a pending read may never settle, and the source's return() waits for that read.
      if (abort.signal.aborted || pendingRead) returned.catch(noop)
      else await returned
    },
  })
  const lifetime = { close, abort: () => void close(), onEnd }
  const closeValue = ownValue(value, lifetime, { abort, gcRegistry: getGcRegistry() })
  setCloseHandlers(value, new WeakMap([[value, closeValue]]))
  return value
}

function isAsyncIterable(value: unknown): value is AsyncIterable<unknown> {
  return typeof (value as AsyncIterable<unknown> | null | undefined)?.[Symbol.asyncIterator] === 'function'
}

// With return() too: a Level cursor's own next() doesn't follow the iterator protocol.
function isAsyncIterator(value: object): value is AsyncIterator<unknown> {
  const { next, return: end } = value as Partial<AsyncIterator<unknown>>
  return typeof next === 'function' && typeof end === 'function'
}
