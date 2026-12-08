export { resolveRoute }
export type { Endpoint }

import { resolveClientConfig } from '../clientConfig.js'
import type { ClientState } from '../createClient.js'
import type { ClientCallContext } from '../withContext.js'
import type { ChannelTransports, StreamTransport } from '../../wire-protocol/constants.js'
import { assertTelefuncUrlOrigin } from './assertTelefuncUrl.js'
import { getSession, type Session } from '../../wire-protocol/channel/client/Session.js'

/** Where a call's HTTP request goes, and how. */
type Endpoint = {
  telefuncUrl: string
  headers: Record<string, string> | undefined
  fetch: typeof globalThis.fetch | undefined
  channel: { transports: ChannelTransports }
  stream: { transport?: StreamTransport } | undefined
}

/** The endpoint of a call over HTTP: its client's, or, for a `.telefunc` file's stub, the client config's, read at each
 *  call; with what `withContext()` gave the call. And the session the call is part of. */
function resolveRoute(client: ClientState | null, options: ClientCallContext | null): Endpoint & { session: Session } {
  const endpoint = client ?? resolveClientConfig()
  const route: Endpoint = {
    telefuncUrl: options?.telefuncUrl ?? endpoint.telefuncUrl,
    // Without per-call headers, the stubs send the client config's `headers` object, which the app may change later.
    headers: options?.headers ? mergeHeaders(endpoint.headers, options.headers) : endpoint.headers,
    fetch: endpoint.fetch,
    channel: { transports: options?.channel?.transports ?? endpoint.channel.transports },
    stream: options?.stream?.transport ? options.stream : endpoint.stream,
  }
  assertTelefuncUrlOrigin(route)
  return { ...route, session: getSession(route.telefuncUrl, client) }
}

/** Header names are case-insensitive: an override replaces the default of any case. */
function mergeHeaders(defaults: Record<string, string> | undefined, overrides: Record<string, string>) {
  const headers = new Headers(defaults)
  for (const [name, value] of Object.entries(overrides)) headers.set(name, value)
  return Object.fromEntries(headers)
}
