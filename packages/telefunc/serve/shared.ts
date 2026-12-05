export { isTelefuncRequest, isWebSocketUpgrade, toResponse }

import type { HttpResponse } from '../node/server/runTelefunc.js'
import {
  REQUEST_KIND_HEADER,
  isTelefuncHttpRequest,
  isTelefuncWebSocketUrl,
} from '../wire-protocol/wire/requestKind.js'

function isTelefuncRequest(request: Request): boolean {
  if (isWebSocketUpgrade(request)) return isTelefuncWebSocketUrl(request.url)
  return isTelefuncHttpRequest(request.url, request.headers.get(REQUEST_KIND_HEADER))
}

function isWebSocketUpgrade(request: Request): boolean {
  return request.headers.get('upgrade')?.toLowerCase() === 'websocket'
}

function toResponse(httpResponse: HttpResponse, extraHeaders?: readonly [string, string][]): Response {
  const headers = new Headers(httpResponse.headers)
  if (extraHeaders) for (const [name, value] of extraHeaders) headers.set(name, value)
  return new Response(httpResponse.getReadableWebStream(), {
    status: httpResponse.statusCode,
    headers,
  })
}
