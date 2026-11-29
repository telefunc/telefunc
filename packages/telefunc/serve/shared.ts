export { isTelefuncRequest, isWebSocketUpgrade, toResponse }

import type { HttpResponse } from '../node/server/runTelefunc.js'
import { getTelefuncUrl } from '../node/server/serverConfig.js'
import { getRequestPathname } from '../utils/getUrlPathname.js'

function isTelefuncRequest(request: Request): boolean {
  return getRequestPathname(request.url) === getTelefuncUrl()
}

function isWebSocketUpgrade(request: Request): boolean {
  return request.headers.get('upgrade')?.toLowerCase() === 'websocket'
}

function toResponse(httpResponse: HttpResponse, extraHeaders?: readonly [string, string][]): Response {
  const headers = new Headers(httpResponse.headers)
  if (extraHeaders) for (const [name, value] of extraHeaders) headers.set(name, value)
  return new Response(httpResponse.statusCode === 204 ? null : httpResponse.getReadableWebStream(), {
    status: httpResponse.statusCode,
    headers,
  })
}
