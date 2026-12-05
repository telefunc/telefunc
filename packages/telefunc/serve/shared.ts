export { isTelefuncRequest, isTelefunctionCall, isWebSocketUpgrade, resolveServeContext, toResponse }
export type { ServeContext }

import type { HttpResponse } from '../node/server/runTelefunc.js'
import type { Telefunc } from '../node/server/context/getContext.js'
import { getTelefuncUrl } from '../node/server/serverConfig.js'
import { REQUEST_KIND } from '../wire-protocol/wire/requestKind.js'

/** The context object, or a function that computes it only for telefunction calls, see https://telefunc.com/getContext */
type ServeContext = Telefunc.Context | (() => Telefunc.Context | Promise<Telefunc.Context>)

function isTelefuncRequest(request: Request): boolean {
  return new URL(request.url).pathname === getTelefuncUrl()
}

/** Whether a request to the Telefunc URL calls a telefunction: WebSocket upgrades and SSE requests never read the context. */
function isTelefunctionCall(method: string | undefined, requestKind: string | string[] | null | undefined): boolean {
  if (method?.toUpperCase() !== 'POST') return false
  return requestKind === REQUEST_KIND.TEXT || requestKind === REQUEST_KIND.BINARY
}

function isWebSocketUpgrade(request: Request): boolean {
  return request.headers.get('upgrade')?.toLowerCase() === 'websocket'
}

async function resolveServeContext(
  context: ServeContext | undefined,
  method: string | undefined,
  requestKind: string | string[] | null | undefined,
): Promise<Telefunc.Context | undefined> {
  if (typeof context !== 'function') return context
  if (!isTelefunctionCall(method, requestKind)) return undefined
  return await context()
}

function toResponse(httpResponse: HttpResponse, extraHeaders?: readonly [string, string][]): Response {
  const headers = new Headers(httpResponse.headers)
  if (extraHeaders) for (const [name, value] of extraHeaders) headers.set(name, value)
  return new Response(httpResponse.getReadableWebStream(), {
    status: httpResponse.statusCode,
    headers,
  })
}
