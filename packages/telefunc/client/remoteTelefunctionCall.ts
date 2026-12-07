export { remoteTelefunctionCall, canonicalHeaders }

import { makeHttpRequest } from './remoteTelefunctionCall/makeHttpRequest.js'
import { throwAbortError } from './remoteTelefunctionCall/errors.js'
import { serializeTelefunctionArguments } from './remoteTelefunctionCall/serializeTelefunctionArguments.js'
import { assertTelefuncUrl, assertTelefuncUrlOrigin } from './remoteTelefunctionCall/assertTelefuncUrl.js'
import { getClientExtensionTypes, resolveClientConfig } from './clientConfig.js'
import { assertUsage } from '../utils/assert.js'
import { isBrowser } from '../utils/isBrowser.js'
import { isReactNative } from '../utils/isReactNative.js'
import { setAbortController } from './abort.js'
import type { ClientState } from '../shared/clientState.js'
import { getPendingContext } from './withContext.js'
import { addAsyncGeneratorInterface } from './remoteTelefunctionCall/asyncGeneratorInterface.js'
import { Session, getPageSession, type ClientSessions } from '../wire-protocol/channel/client/Session.js'
import { DEFAULT_CLIENT_CHANNEL_TRANSPORTS } from '../wire-protocol/constants.js'

function remoteTelefunctionCall(
  telefuncFilePath: string,
  telefunctionName: string,
  telefunctionArgs: unknown[],
  client?: ClientState,
): Promise<unknown> {
  const native = isReactNative()
  const page = isBrowser() && !native
  if (telefuncFilePath !== '' && !page && !native) {
    const { WorkerGlobalScope } = globalThis as typeof globalThis & { WorkerGlobalScope?: typeof Object }
    assertUsage(
      !(typeof WorkerGlobalScope === 'function' && globalThis instanceof WorkerGlobalScope),
      'A browser-transformed .telefunc file cannot be called inside a Web Worker. Use createClient() from "telefunc/client" instead.',
    )
    assertUsage(
      false,
      'A browser-transformed .telefunc file was called on the server. Configure your bundler to keep the server telefunction implementation.',
    )
  }

  const pending = getPendingContext()
  const abortController = new AbortController()
  const signal = pending?.signal
  let result: Promise<unknown>
  if (signal?.aborted) {
    // An aborted call reads none of its arguments.
    abortController.abort()
    result = rejectAborted(telefunctionName, telefuncFilePath)
  } else {
    const config = client
      ? {
          telefuncUrl: client.url,
          headers: client.headers,
          fetch: client.fetch,
          channel: { transports: [...DEFAULT_CLIENT_CHANNEL_TRANSPORTS] },
          stream: undefined,
          ...getClientExtensionTypes(),
        }
      : resolveClientConfig()
    const overrideUrl = pending?.telefuncUrl
    const telefuncUrl = overrideUrl ?? config.telefuncUrl
    const nativeFetch = globalThis.fetch
    const rawFetch = config.fetch ?? nativeFetch
    const customFetch = rawFetch !== nativeFetch
    const overrides = mergeHeaders(undefined, pending?.headers)
    const headers =
      client || !page || overrides ? mergeHeaders(config.headers, overrides) : (config.headers ?? undefined)
    // A binding serves only its own endpoint: another URL, or one naming a host (`//host/path`), may be another service.
    const sameEndpoint = overrideUrl === undefined || overrideUrl === config.telefuncUrl
    const localPath = telefuncUrl.startsWith('/') && !telefuncUrl.startsWith('//')
    const invoke = !page && !customFetch && sameEndpoint && localPath ? client?.invoke : undefined
    if (invoke) {
      result = invoke({
        telefunctionName,
        args: telefunctionArgs,
        headers,
        controller: abortController,
        externalSignal: signal,
      })
    } else {
      // A caller can update the context object after wrapping.
      if (overrideUrl !== undefined) assertTelefuncUrl(telefuncUrl)
      assertTelefuncUrlOrigin(telefuncUrl, customFetch)
      const fetch = customFetch ? rawFetch : rawFetch.bind(globalThis)
      const connectionKey = pending?.channel?.connectionKey
      const session = !page
        ? new Session(true)
        : client
          ? getExplicitSession(client.sessions, rawFetch, telefuncUrl, connectionKey, headers)
          : getPageSession(telefuncUrl)
      const callContext = {
        ...config,
        telefuncFilePath,
        telefunctionName,
        telefuncUrl,
        headers,
        fetch,
        abortController,
        session,
        connectionKey,
        channelIdleTimeout: pending?.channel?.idleTimeout,
        channel: { transports: pending?.channel?.transports ?? config.channel.transports },
        stream: pending?.stream?.transport ? pending.stream : config.stream,
        extensions: pending?.extensions,
      }

      session.startCall()
      const externalAbort = () => abortController.abort()
      let owners = 1
      const release = () => {
        if (--owners === 0) signal?.removeEventListener('abort', externalAbort)
      }
      const retain = () => {
        owners++
        return release
      }
      try {
        if (signal?.aborted) {
          abortController.abort()
          result = rejectAborted(telefunctionName, telefuncFilePath)
          release()
          session.finishCall()
        } else {
          signal?.addEventListener('abort', externalAbort, { once: true })
          const context = { ...callContext, retain: signal ? retain : undefined }
          const request = serializeTelefunctionArguments(context, telefunctionArgs)
          result = runCall({ ...context, ...request }, release)
        }
      } catch (error) {
        release()
        session.finishCall()
        abortController.abort()
        throw error
      }
    }
  }

  setAbortController(result, abortController)
  addAsyncGeneratorInterface(result, abortController)
  return result
}

async function runCall(context: Parameters<typeof makeHttpRequest>[0], release: () => void): Promise<unknown> {
  try {
    return await makeHttpRequest(context)
  } catch (error) {
    context.abortController.abort()
    throw error
  } finally {
    release()
    context.session.finishCall()
  }
}

async function rejectAborted(telefunctionName: string, telefuncFilePath: string): Promise<never> {
  throwAbortError(telefunctionName, telefuncFilePath, undefined)
}

function getExplicitSession(
  byFetch: ClientSessions,
  fetch: typeof globalThis.fetch,
  url: string,
  connectionKey: string | undefined,
  headers: Record<string, string> | undefined,
): Session {
  const key = JSON.stringify([url, connectionKey, canonicalHeaders(headers)])
  let sessions = byFetch.get(fetch)
  if (!sessions) byFetch.set(fetch, (sessions = new Map()))
  const existing = sessions.get(key)
  if (existing) return existing
  const session = new Session(false, () => sessions.delete(key))
  sessions.set(key, session)
  return session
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

function canonicalHeaders(headers: Record<string, string> | undefined): string {
  return headers ? JSON.stringify(Array.from(new Headers(headers))) : ''
}
