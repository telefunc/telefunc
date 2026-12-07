import { AsyncLocalStorage } from 'node:async_hooks'
import { installAsyncMode } from './context.js'

installAsyncMode(AsyncLocalStorage)
