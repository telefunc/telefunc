export { Telefunc }

import crossws from 'crossws/adapters/bun'
import { serve, type ServeContext } from '../node/server/telefunc.js'
import { bindTelefunctions, type Telefunctions } from '../node/server/runTelefunc/telefunctions.js'
import type { Client } from '../client/createClient.js'
import { getTelefuncChannelOptions } from '../wire-protocol/channel/server/ws.js'
import { fixMaxFrameBytes } from '../node/server/serverConfig.js'
import { REQUEST_KIND, REQUEST_KIND_HEADER } from '../wire-protocol/wire/requestKind.js'
import { acceptsWebSocket, isTelefuncRequest, isWebSocketUpgrade, toResponse } from './shared.js'

type BunWs = ReturnType<typeof crossws>
type BunServer = Parameters<BunWs['handleUpgrade']>[1]

type ServeInput = {
  request: Request
  server: BunServer
  context?: ServeContext
}

interface TelefuncServe {
  websocket: BunWs['websocket']
  serve(input: ServeInput): Promise<Response | undefined>
}

type TelefuncOptions<T extends Telefunctions<T>> = {
  /** Telefunctions to serve besides the `.telefunc.js` files: a call that names no file runs one of them. */
  telefunctions?: T
  /** A `createClient()` client whose calls run `telefunctions` in this process, see https://telefunc.com/createClient#server-side-rendering */
  client?: Client<NoInfer<T>>
}

interface Telefunc<T extends Telefunctions<T> = Telefunctions> extends TelefuncServe {}
class Telefunc<T extends Telefunctions<T> = Telefunctions> {
  constructor(options?: TelefuncOptions<T>) {
    return telefunc(options)
  }
}

function telefunc<T extends Telefunctions<T>>({ telefunctions, client }: TelefuncOptions<T> = {}): TelefuncServe {
  bindTelefunctions({ telefunctions, client })
  const ws = crossws(getTelefuncChannelOptions({ copiesOnSend: true }))

  return {
    websocket: {
      ...ws.websocket,
      // Bun drops sends past 16 MiB queued, a gap in a channel; channels bound what waits by `peer.bufferedAmount`.
      backpressureLimit: 0,
      // `Bun.serve()` reads it: a larger message closes the socket before Bun reads it.
      get maxPayloadLength() {
        return fixMaxFrameBytes()
      },
    },
    async serve({ request, server, context }: ServeInput): Promise<Response | undefined> {
      if (!isTelefuncRequest(request)) return undefined
      if (isWebSocketUpgrade(request)) {
        if (!acceptsWebSocket()) return new Response(null, { status: 400 })
        // Bun has answered the handshake: `undefined` would tell the app that the request isn't Telefunc's.
        return (await ws.handleUpgrade(request, server)) ?? new Response(null)
      }
      // Keep the body deadline for RPC uploads, and let quiet streams and SSE wires stay open.
      const sse = request.headers.get(REQUEST_KIND_HEADER) === REQUEST_KIND.SSE
      if (sse) server.timeout(request, 0)
      const httpResponse = await serve({ request, context, telefunctions })
      const response = toResponse(httpResponse)
      const type = response.headers.get('content-type')
      if (!sse && (type === 'application/octet-stream' || type === 'text/event-stream')) server.timeout(request, 0)
      return response
    },
  }
}
