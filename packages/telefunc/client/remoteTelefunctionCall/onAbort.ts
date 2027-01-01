export { onAbort }
export { callOnAbortListeners }

import type { AbortError } from '../../shared/Abort.js'
import { getGlobalObject } from '../../utils/getGlobalObject.js'
import { isBrowser } from '../../utils/isBrowser.js'
import { isReactNative } from '../../utils/isReactNative.js'

type Listener = (err: AbortError) => void

const { listeners } = getGlobalObject('client/onAbort.ts', () => ({ listeners: [] as Listener[] }))

/** On a server, which calls for every user, it does nothing. */
function onAbort(listener: Listener) {
  if (isBrowser() || isReactNative()) listeners.push(listener)
}

function callOnAbortListeners(err: AbortError) {
  for (const listener of listeners) listener(err)
}
