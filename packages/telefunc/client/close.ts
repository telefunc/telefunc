export { close, setCloseHandlers, addCloseHandlers, shareCloseHandlers, isClosable, CLOSE_HANDLERS }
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
  const reached = new Set<object>()
  collectObjects(value, reached)
  const closables = [...reached].filter(isClosable)
  assertUsage(
    closables.length > 0,
    '`close()`: the argument should be what a telefunction returned, or a stream, channel, function or room of it',
  )
  const handlers = closables.flatMap((closable) => closable[CLOSE_HANDLERS])
  await Promise.all(handlers.map(async (closeHandler) => closeHandler()))
}

/** `value` and all in it, looking only into plain objects and arrays: what a telefunction returned, or a copy of it. */
function collectObjects(value: unknown, reached: Set<object>): void {
  if (!isObjectOrFunction(value) || reached.has(value)) return
  reached.add(value)
  if (!Array.isArray(value) && !isPlainObject(value)) return
  for (const item of Object.values(value)) collectObjects(item, reached)
}
