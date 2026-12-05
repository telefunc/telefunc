export { isTelefuncRequest, isWebSocketUpgrade, toResponse }

import type { HttpResponse } from '../node/server/runTelefunc.js'
import { getTelefuncUrl } from '../node/server/serverConfig.js'

function isTelefuncRequest(request: Request): boolean {
  return new URL(request.url).pathname === getTelefuncUrl()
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
