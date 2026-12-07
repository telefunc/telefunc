export { resolveRoute }
export type { HttpRoute }

import { assertTelefuncUrl, assertTelefuncUrlOrigin } from './assertTelefuncUrl.js'
import { getClientExtensionTypes, resolveClientConfig, type ConfigResolved } from '../clientConfig.js'
import type { ClientCallContext } from '../withContext.js'
import type { Call, ClientState } from '../../shared/clientState.js'
import { assertUsage } from '../../utils/assert.js'
import { isBrowser } from '../../utils/isBrowser.js'
import { isReactNative } from '../../utils/isReactNative.js'
import { getCallSession, type Session } from '../../wire-protocol/channel/client/Session.js'
import { DEFAULT_CLIENT_CHANNEL_TRANSPORTS } from '../../wire-protocol/constants.js'

type HttpRoute = Omit<ConfigResolved, 'headers' | 'fetch'> & {
  headers: Record<string, string> | undefined
  fetch: typeof globalThis.fetch
  session: Session
  connectionKey: string | undefined
  channelIdleTimeout: number | undefined
  extensions: ClientCallContext['extensions']
}
type Route = { invoke: (call: Call) => Promise<unknown> } | HttpRoute

/** Where a call goes: into this process, for a client that `new Telefunc({ client })` binds, or over HTTP. */
function resolveRoute(options: ClientCallContext | null, client: ClientState | undefined): Route {
  const target = client ? getClientTarget(client) : resolveClientConfig()
  const telefuncUrl = options?.telefuncUrl ?? target.telefuncUrl
  const rawFetch = target.fetch ?? globalThis.fetch
  const customFetch = rawFetch !== globalThis.fetch
  const onPage = isPage()
  const overrides = mergeHeaders(undefined, options?.headers)
  // The page's stubs send the live `config.headers`.
  const headers =
    client || !onPage || overrides ? mergeHeaders(target.headers, overrides) : (target.headers ?? undefined)

  // A binding serves only its own endpoint: another URL, or one naming a host (`//host/path`), may be another service.
  const ownEndpoint = telefuncUrl === target.telefuncUrl && telefuncUrl.startsWith('/') && !telefuncUrl.startsWith('//')
  if (client?.invoke && ownEndpoint && !customFetch && !onPage) {
    assertUsage(
      !headers,
      'Cannot send HTTP `headers` on an in-process server call. Pass a full `url` or custom `fetch` when HTTP headers are needed.',
    )
    return { invoke: client.invoke }
  }

  // A caller can update the context object after wrapping.
  if (options?.telefuncUrl !== undefined) assertTelefuncUrl(telefuncUrl)
  assertTelefuncUrlOrigin(telefuncUrl, customFetch)
  const connectionKey = options?.channel?.connectionKey
  const session = getCallSession({
    url: telefuncUrl,
    fetch: rawFetch,
    headers,
    connectionKey,
    sessions: client?.sessions,
    onPage,
  })
  return {
    ...target,
    telefuncUrl,
    headers,
    fetch: customFetch ? rawFetch : rawFetch.bind(globalThis),
    session,
    connectionKey,
    channelIdleTimeout: options?.channel?.idleTimeout,
    channel: { transports: options?.channel?.transports ?? target.channel.transports },
    stream: options?.stream?.transport ? options.stream : target.stream,
    extensions: options?.extensions,
  }
}

/** What a `createClient()` client calls: its own URL, headers and fetch, with the defaults of the rest. */
function getClientTarget(client: ClientState): ConfigResolved {
  return {
    telefuncUrl: client.url,
    headers: client.headers ?? null,
    fetch: client.fetch ?? null,
    channel: { transports: [...DEFAULT_CLIENT_CHANNEL_TRANSPORTS] },
    stream: undefined,
    ...getClientExtensionTypes(),
  }
}

/** A browser page: neither React Native nor a server. */
function isPage(): boolean {
  return isBrowser() && !isReactNative()
}

/** Header names are case-insensitive: an override replaces the default of any case. */
function mergeHeaders(
  defaults: Record<string, string> | null | undefined,
  overrides: Record<string, string> | undefined,
): Record<string, string> | undefined {
  if (!defaults && !overrides) return undefined
  const overridden = new Set(Object.keys(overrides ?? {}).map((name) => name.toLowerCase()))
  const kept = Object.entries(defaults ?? {}).filter(([name]) => !overridden.has(name.toLowerCase()))
  const merged = { ...Object.fromEntries(kept), ...overrides }
  return Object.keys(merged).length > 0 ? merged : undefined
}
