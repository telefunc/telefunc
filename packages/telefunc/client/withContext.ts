export { withContext, getPendingContext }
export type { ClientCallContext, StreamTransport }

import { getGlobalObject } from '../utils/getGlobalObject.js'
import { assertDuration } from '../utils/assertDuration.js'
import { TIMER_DELAY_MAX_MS } from '../wire-protocol/constants.js'
import type { StreamTransport, ChannelTransports } from '../wire-protocol/constants.js'

const globalObject = getGlobalObject<{ pendingContext: ClientCallContext | null }>('withContext.ts', {
  pendingContext: null,
})

type StreamCallContext = {
  /** Streamed-value transport — overrides `config.stream.transport` for this call. */
  transport?: StreamTransport
}

type ChannelCallContext = {
  /** Channel transports — overrides `config.channel.transports` for this call. */
  transports?: ChannelTransports
  /** Cache key — calls sharing it share a `ClientConnection`; distinct keys are isolated. */
  connectionKey?: string
  /** Milliseconds to keep the connection alive after its last channel closes. Use `0` to close it after the pending sends.
   * https://telefunc.com/withContext
   * @default 60000
   */
  idleTimeout?: number
}

/** Per-call context options for the HTTP transport layer. */
type ClientCallContext = {
  /** AbortSignal to cancel the telefunc call. */
  signal?: AbortSignal
  /** Additional HTTP headers for this call. */
  headers?: Record<string, string>
  /** Override `config.telefuncUrl` for this call and any of its channels. */
  telefuncUrl?: string
  /** Streamed-value transport overrides for this call. */
  stream?: StreamCallContext
  /** Channel transport overrides for this call. */
  channel?: ChannelCallContext
  /** Per-call extension data, keyed by extension name. */
  extensions?: Record<string, Record<string, unknown>>
}

/** Wraps a telefunction with per-call context such as an abort signal, headers, or transport settings.
 * https://telefunc.com/withContext
 */
function withContext<F extends (...args: any[]) => any>(telefunc: F, context: ClientCallContext): F {
  const idleTimeout = context.channel?.idleTimeout
  if (idleTimeout !== undefined) {
    assertDuration(idleTimeout, "withContext()'s channel.idleTimeout", TIMER_DELAY_MAX_MS, 'the longest a timer waits')
  }
  return ((...args: any[]) => {
    globalObject.pendingContext = context
    try {
      return telefunc(...args)
    } finally {
      globalObject.pendingContext = null
    }
  }) as F
}

// A closure such as `() => onGetPosts()` may call the generated stub without forwarding context.
function getPendingContext(): ClientCallContext | null {
  const ctx = globalObject.pendingContext
  globalObject.pendingContext = null
  return ctx
}
