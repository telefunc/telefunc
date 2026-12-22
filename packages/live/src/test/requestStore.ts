import { AsyncLocalStorage } from 'node:async_hooks'
import { getGlobalObject } from '../../../telefunc/dist/utils/getGlobalObject.js'

/** The store telefunc keeps its context in (`getRawContext()`): a call run in it with `{ [REQUEST_CONTEXT]: … }` is one
 *  of that request, as a telefunction's. */
export const requestStore = getGlobalObject<{ asyncStore: AsyncLocalStorage<object> }>('context/context.ts', () => ({
  asyncStore: new AsyncLocalStorage(),
})).asyncStore
