export { Telefunc }

import crossws from 'crossws/adapters/bun'
import { serve } from '../node/server/telefunc.js'
import { assertTelefunctions, type Telefunctions } from '../node/server/runTelefunc/valueCatalog.js'
import type { Telefunc as TelefuncNamespace } from '../node/server/context/getContext.js'
import { getServerConfig } from '../node/server/serverConfig.js'
import { getTelefuncChannelOptions } from '../wire-protocol/channel/server/ws.js'
import { CHANNEL_TRANSPORT, WIRE_MAX_RAW_FRAME_BYTES } from '../wire-protocol/constants.js'
import { REQUEST_KIND, REQUEST_KIND_HEADER } from '../wire-protocol/wire/requestKind.js'
import { isTelefuncRequest, isWebSocketUpgrade, toResponse } from './shared.js'

type BunWs = ReturnType<typeof crossws>
type BunServer = Parameters<BunWs['handleUpgrade']>[1]

type ServeInput = {
  request: Request
  server: BunServer
  context?: TelefuncNamespace.Context
}

type TelefuncOptions = {
  /** Telefunctions to serve without `.telefunc.js` files: the client calls them with `createClient()`, see https://telefunc.com/nestjs */
  telefunctions?: Telefunctions
}

interface TelefuncServe {
  websocket: BunWs['websocket']
  serve(input: ServeInput): Promise<Response | undefined>
}

interface Telefunc extends TelefuncServe {}
class Telefunc {
  constructor(options?: TelefuncOptions) {
    return telefunc(options)
  }
}

function telefunc({ telefunctions }: TelefuncOptions = {}): TelefuncServe {
  if (telefunctions) assertTelefunctions(telefunctions)
  const ws = crossws(getTelefuncChannelOptions({ copiesOnSend: true }))

  return {
    websocket: {
      ...ws.websocket,
      // Bun drops sends past 16 MiB queued, a gap in a channel; channels bound what waits by `peer.bufferedAmount`.
      backpressureLimit: 0,
      // Bun closes the socket on a message over 16 MiB by default, below the frames telefunc accepts.
      maxPayloadLength: WIRE_MAX_RAW_FRAME_BYTES,
    },
    async serve({ request, server, context }: ServeInput): Promise<Response | undefined> {
      if (!(await isTelefuncRequest(request, telefunctions))) return undefined
      const config = getServerConfig()
      if (isWebSocketUpgrade(request)) {
        if (!config.channel.transports.includes(CHANNEL_TRANSPORT.WS)) return new Response(null, { status: 400 })
        return ws.handleUpgrade(request, server) as Response | Promise<Response>
      }
      // Keep the body deadline for RPC uploads, and let quiet streams and SSE wires stay open.
      const sse = request.headers.get(REQUEST_KIND_HEADER) === REQUEST_KIND.SSE
      if (sse) server.timeout(request, 0)
      const httpResponse = await serve(context ? { request, context, telefunctions } : { request, telefunctions })
      const response = toResponse(httpResponse)
      const type = response.headers.get('content-type')
      if (!sse && (type === 'application/octet-stream' || type === 'text/event-stream')) server.timeout(request, 0)
      return response
    },
  }
}
