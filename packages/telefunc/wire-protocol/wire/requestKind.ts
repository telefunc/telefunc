export { REQUEST_KIND, REQUEST_KIND_HEADER, getMarkedRequestUrl, getRequestKind, namesWireVersion, getSessionToken }
export { isTelefuncHttpRequest, isTelefuncWebSocketUrl }

import { WIRE_VERSION } from '../constants.js'
import { readRequestUrl } from '../../utils/readRequestUrl.js'

const REQUEST_KIND_PARAM = '_telefunc'
const REQUEST_KIND_HEADER = 'x-telefunc-request'

const REQUEST_KIND = {
  TEXT: 'txt',
  SSE: 'sse',
  BINARY: 'bin',
  WS: 'ws',
  INVALID: 'invalid',
} as const

type RequestKind = Exclude<(typeof REQUEST_KIND)[keyof typeof REQUEST_KIND], 'invalid'>
type HttpRequestKind = Exclude<RequestKind, 'ws'>

function getMarkedRequestUrl(telefuncUrl: string, requestKind: RequestKind): string {
  const base = typeof window === 'undefined' ? undefined : window.location.href
  const url = new URL(telefuncUrl, base)
  url.searchParams.set(REQUEST_KIND_PARAM, requestKind)
  return url.href
}

function isHttpRequestKind(kind: string | null): kind is HttpRequestKind {
  return kind === REQUEST_KIND.TEXT || kind === REQUEST_KIND.SSE || kind === REQUEST_KIND.BINARY
}

/** Whether an HTTP request is Telefunc's, on any path: it carries the `x-telefunc-request` header or an HTTP
 *  `_telefunc` URL parameter. One with the parameter alone is claimed too, so that `getRequestKind()` refuses it. */
function isTelefuncHttpRequest(url: string, kindHeader: string | string[] | null | undefined): boolean {
  const parsed = readRequestUrl(url)
  if (parsed === null) return false
  if (kindHeader !== null && kindHeader !== undefined) return true
  return isHttpRequestKind(parsed.searchParams.get(REQUEST_KIND_PARAM))
}

/** Whether a WebSocket handshake is Telefunc's, on any path. */
function isTelefuncWebSocketUrl(url: string): boolean {
  return readRequestUrl(url)?.searchParams.get(REQUEST_KIND_PARAM) === REQUEST_KIND.WS
}

function getRequestKind(request: Pick<Request, 'url' | 'headers'>): HttpRequestKind | typeof REQUEST_KIND.INVALID {
  const url = readRequestUrl(request.url)
  if (url === null) return REQUEST_KIND.INVALID

  // Required, never inferred from the URL: a cross-site page can't send a custom header without a CORS preflight.
  const headerKind = request.headers.get(REQUEST_KIND_HEADER)
  if (!isHttpRequestKind(headerKind)) return REQUEST_KIND.INVALID
  const urlKind = url.searchParams.get(REQUEST_KIND_PARAM)
  if (urlKind !== null && urlKind !== headerKind) return REQUEST_KIND.INVALID
  return headerKind
}

/** Whether a channel request names this server's `WIRE_VERSION`, as the page's `getWireUrl` does. */
function namesWireVersion(request: Pick<Request, 'url'>): boolean {
  return readRequestUrl(request.url)?.searchParams.get('wire') === String(WIRE_VERSION)
}

/** The session token the page's `getSessionUrl` names on its calls and its wire. */
function getSessionToken(request: Pick<Request, 'url'>): string | undefined {
  return readRequestUrl(request.url)?.searchParams.get('session') ?? undefined
}
