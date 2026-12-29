export { close, setCloseHandler, addCloseHandlers, shareCloseHandlers, isClosable }
export type { CloseHandler }

import { assert, assertUsage } from '../utils/assert.js'
import { getGlobalObject } from '../utils/getGlobalObject.js'
import { isObjectOrFunction } from '../utils/isObjectOrFunction.js'
import { isPlainObject } from '../utils/isPlainObject.js'

type CloseHandler = () => void | Promise<unknown>

/** What ends each value a telefunction returned. Global, as an app can load two copies of this file. */
const { closeHandlers } = getGlobalObject('client/close.ts', () => ({
  closeHandlers: new WeakMap<object, CloseHandler[]>(),
}))

/** `close(value)` calls `closeHandler`, and none it called before. */
function setCloseHandler(value: object, closeHandler: CloseHandler): void {
  closeHandlers.set(value, [closeHandler])
}

/** `close(value)` calls `added` too. */
function addCloseHandlers(value: object, added: CloseHandler[]): void {
  closeHandlers.set(value, [...(closeHandlers.get(value) ?? []), ...added])
}

/** `close(child)` closes `owner`. */
function shareCloseHandlers(child: object, owner: object): void {
  const handlers = closeHandlers.get(owner)
  assert(handlers)
  closeHandlers.set(child, handlers)
}

function isClosable(value: object): boolean {
  return closeHandlers.has(value)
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
  const handlers = closables.flatMap((closable) => closeHandlers.get(closable) ?? [])
  await Promise.all(handlers.map(async (closeHandler) => closeHandler()))
}

/** `value` and all in it, looking only into plain objects and arrays: what a telefunction returned, or a copy of it. */
function collectObjects(value: unknown, reached: Set<object>): void {
  if (!isObjectOrFunction(value) || reached.has(value)) return
  reached.add(value)
  if (!Array.isArray(value) && !isPlainObject(value)) return
  for (const item of Object.values(value)) collectObjects(item, reached)
}
