export { isTelefuncRequest, isWebSocketUpgrade, getUpgradeRefusal, toResponse }

import type { HttpResponse } from '../node/server/runTelefunc.js'
import { handleError } from '../node/server/runTelefunc/handleError.js'
import { waitForBuildSettings } from '../node/server/runTelefunc/loadTelefuncFilesUsingVite.js'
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

/** The status refusing a WebSocket upgrade, once the build's settings are applied: 500 where they failed to load, 400
 *  where they exclude WebSocket. */
async function getUpgradeRefusal(): Promise<500 | 400 | null> {
  try {
    await waitForBuildSettings()
  } catch (err) {
    handleError(err)
    return 500
  }
  if (!getServerConfig().channel.transports.includes(CHANNEL_TRANSPORT.WS)) return 400
  return null
}

function toResponse(httpResponse: HttpResponse, extraHeaders?: readonly [string, string][]): Response {
  const headers = new Headers(httpResponse.headers)
  if (extraHeaders) for (const [name, value] of extraHeaders) headers.set(name, value)
  return new Response(httpResponse.getReadableWebStream(), {
    status: httpResponse.statusCode,
    headers,
  })
}
