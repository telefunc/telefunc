export { resolveEndpoint }
export type { Endpoint }

import { resolveClientConfig } from '../clientConfig.js'
import type { ClientState } from '../clientState.js'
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
function resolveEndpoint(
  client: ClientState | null,
  options: ClientCallContext | null,
): Endpoint & { session: Session } {
  const defaults = client ?? resolveClientConfig()
  const endpoint: Endpoint = {
    telefuncUrl: options?.telefuncUrl ?? defaults.telefuncUrl,
    // Without per-call headers, the stubs send the client config's `headers` object, which the app may change later.
    headers: options?.headers ? mergeHeaders(defaults.headers, options.headers) : defaults.headers,
    fetch: defaults.fetch,
    // A copy: a cold call opens its channels once their code loaded, on the transports of its invocation.
    channel: { transports: [...(options?.channel?.transports ?? defaults.channel.transports)] },
    stream: options?.stream?.transport ? options.stream : defaults.stream,
  }
  assertTelefuncUrlOrigin(endpoint)
  return { ...endpoint, session: getSession(endpoint.telefuncUrl, client) }
}

/** Header names are case-insensitive: an override replaces the default of any case. */
function mergeHeaders(defaults: Record<string, string> | undefined, overrides: Record<string, string>) {
  const headers = new Headers(defaults)
  for (const [name, value] of Object.entries(overrides)) headers.set(name, value)
  return Object.fromEntries(headers)
}
