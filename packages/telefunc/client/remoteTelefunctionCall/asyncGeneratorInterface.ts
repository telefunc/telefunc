export { addAsyncGeneratorInterface }

import { addAsyncGeneratorMethods, resolveGenerator } from '../../utils/addAsyncGeneratorMethods.js'
import { setCloseHandlers } from '../close.js'

/** Lets `for await...of` run on a call itself, and `close()` end it before the response arrives. */
function addAsyncGeneratorInterface(promise: Promise<unknown>) {
  const getGenerator = resolveGenerator(promise)
  setCloseHandlers(promise, [
    () => {
      // Awaiting the call reports its error.
      void getGenerator()
        .then((generator) => generator.return(undefined))
        .catch(() => {})
    },
  ])
  addAsyncGeneratorMethods(promise, { getGenerator })
}
