export { isTelefuncRequest, isWebSocketUpgrade, resolveUpgradeRefusal, toResponse }

import type { HttpResponse } from '../node/server/runTelefunc.js'
import { getViteDevServer } from '../node/server/globalContext.js'
import { handleError } from '../node/server/runTelefunc/handleError.js'
import { applyViteBuildConfig } from '../node/server/runTelefunc/loadTelefuncFilesUsingVite.js'
import { config, getServerConfig } from '../node/server/serverConfig.js'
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

/** Applies Vite's build config when present and returns the refusal status for a WebSocket upgrade (500 on load failure,
 *  400 when WebSocket is disabled), or `null` when allowed. */
async function resolveUpgradeRefusal(): Promise<500 | 400 | null> {
  if (!getViteDevServer() && !config.telefuncFiles) {
    try {
      await applyViteBuildConfig()
    } catch (err) {
      handleError(err)
      return 500
    }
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
