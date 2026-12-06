export { remoteTelefunctionCall, mergeHeaders, canonicalHeaders }

import { makeHttpRequest } from './remoteTelefunctionCall/makeHttpRequest.js'
import { throwAbortError } from './remoteTelefunctionCall/errors.js'
import { serializeTelefunctionArguments } from './remoteTelefunctionCall/serializeTelefunctionArguments.js'
import { resolveTelefuncUrl } from './remoteTelefunctionCall/resolveTelefuncUrl.js'
import { resolveClientConfig } from './clientConfig.js'
import { assertUsage } from '../utils/assert.js'
import { isBrowser } from '../utils/isBrowser.js'
import { isReactNative } from '../utils/isReactNative.js'
import { setAbortController } from './abort.js'
import { getLocalTelefunctions } from '../shared/localTelefunctions.js'
import { callLocalTelefunction } from './remoteTelefunctionCall/callLocalTelefunction.js'
import { getPendingContext } from './withContext.js'
import { addAsyncGeneratorInterface } from './remoteTelefunctionCall/asyncGeneratorInterface.js'
import { Session, getPageSession, type ClientSessions } from '../wire-protocol/channel/client/Session.js'
import type { ClientOptions } from './createClient.js'

function remoteTelefunctionCall(
  telefuncFilePath: string,
  telefunctionName: string,
  telefunctionArgs: unknown[],
  explicit?: { options: ClientOptions; sessions: ClientSessions; client: object },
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
    const config = resolveClientConfig()
    const url = pending?.telefuncUrl ?? explicit?.options.url ?? config.telefuncUrl
    const nativeFetch = globalThis.fetch
    const rawFetch = explicit?.options.fetch ?? config.fetch ?? nativeFetch
    const customFetch = rawFetch !== nativeFetch
    const overrides = mergeHeaders(explicit?.options.headers, pending?.headers)
    const headers =
      explicit || !page || overrides ? mergeHeaders(config.headers, overrides) : (config.headers ?? undefined)
    if (!page && explicit && !customFetch && url.startsWith('/')) {
      const local = getLocalTelefunctions(explicit.client)
      if (local) {
        const { telefunctions, captureContext } = local
        assertUsage(
          !headers || Object.keys(headers).length === 0,
          'Cannot send HTTP `headers` on an in-process server call. Pass a full `url` or custom `fetch` when HTTP headers are needed.',
        )
        const fn = Object.hasOwn(telefunctions, telefunctionName) ? telefunctions[telefunctionName] : undefined
        assertUsage(
          typeof fn === 'function',
          `No in-process telefunction named "${telefunctionName}" was provided to \`new Telefunc()\`.`,
        )
        return callLocalTelefunction(fn, telefunctionArgs, abortController, signal, captureContext, {
          telefunctionName,
          telefuncFilePath,
        })
      }
    }
    const telefuncUrl = resolveTelefuncUrl(url, customFetch)
    const fetch = customFetch ? rawFetch : rawFetch.bind(globalThis)
    const connectionKey = pending?.channel?.connectionKey
    const session = !page
      ? new Session(true)
      : explicit
        ? getExplicitSession(explicit.sessions, rawFetch, telefuncUrl, connectionKey, headers)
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
    signal?.addEventListener('abort', externalAbort, { once: true })
    if (signal?.aborted) externalAbort()

    try {
      if (abortController.signal.aborted) {
        result = rejectAborted(telefunctionName, telefuncFilePath)
        release()
        session.finishCall()
      } else {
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
