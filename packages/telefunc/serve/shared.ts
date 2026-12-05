export { isTelefuncRequest, isWebSocketUpgrade, toResponse }

import type { HttpResponse } from '../node/server/runTelefunc.js'
import { isTelefuncUrl } from '../node/server/isTelefuncUrl.js'
import type { Telefunctions } from '../node/server/runTelefunc/valueCatalog.js'

function isTelefuncRequest(request: Request, telefunctions: Telefunctions | undefined): Promise<boolean> {
  return isTelefuncUrl(new URL(request.url).pathname, telefunctions)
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
