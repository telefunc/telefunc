import type { config as ClientConfig } from '../client/clientConfig.js'
import type { Client, ClientOptions, createClient as ClientCreateClient } from '../client/createClient.js'
import { defineClientCallerMeta } from '../client/clientCallerMeta.js'

// no-op
/** The client's config, which code shared with the client writes to on the server too: here, writes do nothing. */
const config: typeof ClientConfig = { stream: {}, channel: {}, extensions: [] }
export { config, config as telefuncConfig }
export const onAbort = () => {}
export const abort = () => {}
export const close = () => {}
export { Abort } from './server/Abort.js'
export { ConnectionError } from '../client/ConnectionError.js'
export { ShieldValidationError, isShieldValidationError } from '../shared/ShieldValidationError.js'
export { NetworkError } from '../shared/NetworkError.js'
export {
  ChannelClosedError,
  ChannelOverflowError,
  ChannelCloseUnknownError,
} from '../wire-protocol/channel/channelErrors.js'
export const withContext = <F extends (...args: any[]) => any>(fn: F, _ctx?: any): F => fn
export const createClient: typeof ClientCreateClient = <Api>(options: ClientOptions = {}) => {
  const callers = new Map<string, () => void>()
  return new Proxy({} as Client<Api>, {
    get(_target, prop) {
      if (prop === 'then' || typeof prop !== 'string') return undefined
      let caller = callers.get(prop)
      if (!caller) {
        caller = () => {}
        defineClientCallerMeta(caller, prop, options)
        callers.set(prop, caller)
      }
      return caller
    },
  })
}
export type { Client, ClientOptions }
/** @deprecated */
export const onTelefunctionRemoteCallError = () => {}
