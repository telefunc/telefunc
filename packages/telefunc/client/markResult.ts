export { markResult }

import { isObjectOrFunction } from '../utils/isObjectOrFunction.js'
import { ABORT_CONTROLLER, setAbortController } from './abort.js'
import { addCloseHandlers, CLOSE_HANDLERS, type CloseHandler } from './close.js'

type ResultMarks = {
  controller: AbortController
  closeHandlers: CloseHandler[]
  /** The call returned, or was passed, something `close()` ends. */
  isLive: boolean
}

/** Makes `abort()` and `close()` take `result`, what a call returned. */
function markResult(result: unknown, { controller, closeHandlers, isLive }: ResultMarks): void {
  if (!isObjectOrFunction(result) || !Object.isExtensible(result)) return
  setAbortController(result, controller)
  addCloseHandlers(result, closeHandlers)
  // A spread of a live result copies the marks; `toEqual()` sees none on data alone.
  if (isLive) return
  for (const mark of [ABORT_CONTROLLER, CLOSE_HANDLERS]) Object.defineProperty(result, mark, { enumerable: false })
}
