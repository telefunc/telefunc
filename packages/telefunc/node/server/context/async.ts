import { AsyncLocalStorage } from 'node:async_hooks'
import { enterProvidedContext, getScopedContext, installAsyncMode } from './context.js'
import { composeContext } from './getContext.js'

installAsyncMode(AsyncLocalStorage, (context) => enterProvidedContext(composeContext(getScopedContext(), context)))
