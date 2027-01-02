export { REQUEST_KIND, REQUEST_KIND_HEADER, REQUEST_KIND_PARAM, getRequestKind, namesWireVersion, getSessionToken }
export type { RequestKind }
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
  LEAVE: 'leave',
  INVALID: 'invalid',
  WRONG_VERSION: 'wrong-version',
} as const

type RequestKind = Exclude<(typeof REQUEST_KIND)[keyof typeof REQUEST_KIND], 'invalid' | 'wrong-version'>
type HttpRequestKind = Exclude<RequestKind, 'ws'>

function isHttpRequestKind(kind: string | null): kind is HttpRequestKind {
  return (
    kind === REQUEST_KIND.TEXT ||
    kind === REQUEST_KIND.SSE ||
    kind === REQUEST_KIND.BINARY ||
    kind === REQUEST_KIND.LEAVE
  )
}

/** Whether an HTTP request is Telefunc's, on any path: it carries the `x-telefunc-request` header or an HTTP
 *  `_telefunc` URL parameter. One with the parameter alone is claimed too, so that `getRequestKind()` refuses it. */
function isTelefuncHttpRequest(url: string, hasKindHeader: boolean): boolean {
  const parsed = readRequestUrl(url)
  if (parsed === null) return false
  if (hasKindHeader) return true
  return isHttpRequestKind(parsed.searchParams.get(REQUEST_KIND_PARAM))
}

/** Whether a WebSocket handshake is Telefunc's, on any path. */
function isTelefuncWebSocketUrl(url: string): boolean {
  return readRequestUrl(url)?.searchParams.get(REQUEST_KIND_PARAM) === REQUEST_KIND.WS
}

function getRequestKind(request: Pick<Request, 'url' | 'headers'>) {
  const url = readRequestUrl(request.url)
  if (url === null) return REQUEST_KIND.INVALID

  // Required, never inferred from the URL: a cross-site page can't send a custom header without a CORS preflight.
  const headerKind = request.headers.get(REQUEST_KIND_HEADER)
  if (!isHttpRequestKind(headerKind)) return REQUEST_KIND.INVALID
  const urlKind = url.searchParams.get(REQUEST_KIND_PARAM)
  if (urlKind !== null && urlKind !== headerKind) return REQUEST_KIND.INVALID
  if (!namesWireVersion(url)) return REQUEST_KIND.WRONG_VERSION
  return headerKind
}

function namesWireVersion(url: URL | null): boolean {
  return url?.searchParams.get('wire') === String(WIRE_VERSION)
}

/** The session token the client's `Session` names on its calls and its wire. */
function getSessionToken(request: Pick<Request, 'url'>): string | undefined {
  return readRequestUrl(request.url)?.searchParams.get('session') ?? undefined
}
