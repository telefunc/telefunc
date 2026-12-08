export { Telefunc }

import crossws from 'crossws/adapters/bun'
import { serve } from '../node/server/telefunc.js'
import { assertTelefunctions, type Telefunctions } from '../node/server/runTelefunc/telefunctions.js'
import type { Telefunc as TelefuncNamespace } from '../node/server/context/getContext.js'
import { getTelefuncChannelOptions } from '../wire-protocol/channel/server/ws.js'
import { WIRE_MAX_RAW_FRAME_BYTES } from '../wire-protocol/constants.js'
import { REQUEST_KIND, REQUEST_KIND_HEADER } from '../wire-protocol/wire/requestKind.js'
import { getUpgradeRefusal, isTelefuncRequest, isWebSocketUpgrade, toResponse } from './shared.js'

type BunWs = ReturnType<typeof crossws>
type BunServer = Parameters<BunWs['handleUpgrade']>[1]

type ServeInput = {
  request: Request
  server: BunServer
  context?: TelefuncNamespace.Context
}

interface TelefuncServe {
  websocket: BunWs['websocket']
  serve(input: ServeInput): Promise<Response | undefined>
}

type TelefuncOptions = {
  /** Telefunctions to serve besides the `.telefunc.js` files: a call that names no file runs one of them. */
  telefunctions?: Telefunctions
}

interface Telefunc extends TelefuncServe {}
class Telefunc {
  constructor(options?: TelefuncOptions) {
    return telefunc(options)
  }
}

function telefunc({ telefunctions }: TelefuncOptions = {}): TelefuncServe {
  if (telefunctions !== undefined) assertTelefunctions(telefunctions)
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
      if (!isTelefuncRequest(request)) return undefined
      if (isWebSocketUpgrade(request)) {
        const refusal = await getUpgradeRefusal()
        if (refusal !== null) return new Response(null, { status: refusal })
        return ws.handleUpgrade(request, server) as Response | Promise<Response>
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
