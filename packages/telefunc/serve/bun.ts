export { Telefunc }

import crossws from 'crossws/adapters/bun'
import { serve } from '../node/server/telefunc.js'
import { getServerConfig } from '../node/server/serverConfig.js'
import { getTelefuncChannelOptions } from '../wire-protocol/channel/server/ws.js'
import { CHANNEL_TRANSPORT, WIRE_MAX_RAW_FRAME_BYTES } from '../wire-protocol/constants.js'
import { REQUEST_KIND, REQUEST_KIND_HEADER } from '../wire-protocol/wire/requestKind.js'
import { isTelefuncRequest, isWebSocketUpgrade, resolveServeContext, toResponse } from './shared.js'
import type { ServeContext } from './shared.js'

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

interface Telefunc extends TelefuncServe {}
class Telefunc {
  constructor() {
    return telefunc()
  }
}

function telefunc(): TelefuncServe {
  const ws = crossws(getTelefuncChannelOptions({ copiesOnSend: true }))

  return {
    websocket: {
      ...ws.websocket,
      // Bun drops sends past 16 MiB queued, a gap in a channel; channels bound what waits by `peer.bufferedAmount`.
      backpressureLimit: 0,
      // Bun closes the socket on a message over 16 MiB by default, below the frames telefunc accepts.
      maxPayloadLength: WIRE_MAX_RAW_FRAME_BYTES,
    },
    async serve({ request, server, context: serveContext }: ServeInput): Promise<Response | undefined> {
      if (!isTelefuncRequest(request)) return undefined
      const config = getServerConfig()
      if (isWebSocketUpgrade(request)) {
        if (!config.channel.transports.includes(CHANNEL_TRANSPORT.WS)) return new Response(null, { status: 400 })
        return ws.handleUpgrade(request, server) as Response | Promise<Response>
      }
      // Keep the body deadline for RPC uploads, and let quiet streams and SSE wires stay open.
      const sse = request.headers.get(REQUEST_KIND_HEADER) === REQUEST_KIND.SSE
      if (sse) server.timeout(request, 0)
      const context = await resolveServeContext(serveContext, request.method, request.headers.get(REQUEST_KIND_HEADER))
      const httpResponse = await serve(context ? { request, context } : { request })
      const response = toResponse(httpResponse)
      const type = response.headers.get('content-type')
      if (!sse && (type === 'application/octet-stream' || type === 'text/event-stream')) server.timeout(request, 0)
      return response
    },
  }
}
