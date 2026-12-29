export { isTelefuncRequest, isWebSocketUpgrade, acceptsWebSocket, toResponse }

import type { HttpResponse } from '../node/server/runTelefunc.js'
import { getServerConfig } from '../node/server/serverConfig.js'
import { CHANNEL_TRANSPORT } from '../wire-protocol/constants.js'
import {
  REQUEST_KIND_HEADER,
  isTelefuncHttpRequest,
  isTelefuncWebSocketUrl,
} from '../wire-protocol/wire/requestKind.js'

function isTelefuncRequest(request: Request): boolean {
  if (isWebSocketUpgrade(request)) return isTelefuncWebSocketUrl(request.url)
  return isTelefuncHttpRequest(request.url, request.headers.has(REQUEST_KIND_HEADER))
}

function isWebSocketUpgrade(request: Request): boolean {
  return request.headers.get('upgrade')?.toLowerCase() === 'websocket'
}

/** Whether the server takes WebSocket upgrades, as `config.channel.transports` says. */
function acceptsWebSocket(): boolean {
  return getServerConfig().channel.transports.includes(CHANNEL_TRANSPORT.WS)
}

function toResponse(httpResponse: HttpResponse, extraHeaders?: readonly [string, string][]): Response {
  const headers = new Headers(httpResponse.headers)
  if (extraHeaders) for (const [name, value] of extraHeaders) headers.set(name, value)
  return new Response(httpResponse.getReadableWebStream(), {
    status: httpResponse.statusCode,
    headers,
  })
}
