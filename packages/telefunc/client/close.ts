export { close, closeCall, setCloseHandlers, addCloseHandlers, shareCloseHandlers, isClosable, hasNothingToClose }
export type { CloseHandler }

import { assert, assertUsage } from '../utils/assert.js'
import { isObjectOrFunction } from '../utils/isObjectOrFunction.js'
import { isPlainObject } from '../utils/isPlainObject.js'

const CLOSE_HANDLERS = Symbol.for('telefuncClose')

type CloseHandler = () => void | Promise<unknown>

/** Carries what ends it, which a spread copies and a framework's proxy, such as Vue's, passes on. */
type Closable = { [CLOSE_HANDLERS]: CloseHandler[] }

function setCloseHandlers(value: object, closeHandlers: CloseHandler[]): void {
  // Not an assignment, which throws on a frozen object.
  Reflect.set(value, CLOSE_HANDLERS, closeHandlers)
}

/** `close(value)` calls `added` too. */
function addCloseHandlers(value: object, added: CloseHandler[]): void {
  if (isClosable(value)) added = [...value[CLOSE_HANDLERS], ...added]
  setCloseHandlers(value, added)
}

/** `close(child)` closes `owner`. */
function shareCloseHandlers(child: object, owner: object): void {
  assert(isClosable(owner))
  setCloseHandlers(child, owner[CLOSE_HANDLERS])
}

function isClosable(value: object): value is Closable {
  return Object.hasOwn(value, CLOSE_HANDLERS)
}

/** Gracefully close what a telefunction returned, or one value of it, such as a channel or a room.
 *
 *  `await close(call)` waits for the call to settle, then closes what it returned.
 *  Closes for you only: others stay in the room.
 *
 *  ```ts
 *  import { close } from 'telefunc/client'
 *  const { room, channel } = await onOpenChat()
 *  close(channel)
 *  ```
 *
 *  https://telefunc.com/close
 */
async function close(value: object): Promise<void> {
  const closables = closablesIn(value)
  assertUsage(
    closables.length > 0 || isData(value),
    '`close()`: the argument should be what a telefunction returned, or a stream, channel, function or room of it',
  )
  await closeAll(closables)
}

/** `closeSent` closes what the page sent with the call, such as a callback. */
async function closeCall(call: Promise<unknown>, closeSent: CloseHandler[]): Promise<void> {
  let value: unknown
  try {
    value = await call
  } catch {
    // Awaiting the call reports its error, which also ended what the page sent.
    return
  }
  await closeAll(closablesIn(value), closeSent)
}

async function closeAll(closables: Closable[], closeSent: CloseHandler[] = []): Promise<void> {
  const handlers = closables.flatMap((closable) => closable[CLOSE_HANDLERS])
  // An object that the call returned carries `closeSent` already.
  const added = closeSent.filter((closeHandler) => !handlers.includes(closeHandler))
  await Promise.all([...handlers, ...added].map(async (closeHandler) => closeHandler()))
}

/** Whether `value` is data alone, such as a result with no stream in it. */
function hasNothingToClose(value: unknown): boolean {
  return isData(value) && closablesIn(value).length === 0
}

/** What `close(value)` ends: `value`, and what is in it, looking only into plain objects and arrays. */
function closablesIn(value: unknown): Closable[] {
  const closables: Closable[] = []
  collectClosables(value, new Set(), closables)
  return closables
}

function collectClosables(value: unknown, reached: Set<object>, closables: Closable[]): void {
  if (!isObjectOrFunction(value) || reached.has(value)) return
  reached.add(value)
  if (isClosable(value)) closables.push(value)
  if (!isContainer(value)) return
  for (const item of Object.values(value)) collectClosables(item, reached, closables)
}

function isContainer(value: unknown): value is object {
  return Array.isArray(value) || isPlainObject(value)
}

/** The objects @brillout/json-serializer returns, and blobs (including files). */
function isData(value: unknown): boolean {
  return (
    isContainer(value) ||
    value instanceof Date ||
    value instanceof RegExp ||
    value instanceof Map ||
    value instanceof Set ||
    value instanceof Uint8Array ||
    value instanceof Blob
  )
}
