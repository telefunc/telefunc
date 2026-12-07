export { installAsyncContext }

import { AsyncLocalStorage } from 'node:async_hooks'
import { installAsyncMode } from './context.js'

installAsyncMode(AsyncLocalStorage)

/** Takes `AsyncLocalStorage` from its caller, so that a runtime that may lack `node:async_hooks` loads it itself. */
function installAsyncContext(AsyncLocalStorageClass: typeof AsyncLocalStorage): void {
  installAsyncMode(AsyncLocalStorageClass)
}
