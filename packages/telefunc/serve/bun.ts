export { Telefunc }

import crossws from 'crossws/adapters/bun'
import { AsyncLocalStorage } from 'node:async_hooks'
import { serve } from '../node/server/telefunc.js'
import { registerAsyncStorage } from '../node/server/context/context.js'
import {
  configureTelefunctions,
  type Telefunctions,
  type TelefunctionsOption,
} from '../node/server/runTelefunc/valueCatalog.js'
import type { Telefunc as TelefuncNamespace } from '../node/server/context/getContext.js'
import { getServerConfig } from '../node/server/serverConfig.js'
import { configReady } from '../node/server/runTelefunc/viteCatalog.js'
import { getTelefuncChannelOptions } from '../wire-protocol/channel/server/ws.js'
import { CHANNEL_TRANSPORT, WIRE_MAX_RAW_FRAME_BYTES } from '../wire-protocol/constants.js'
import { REQUEST_KIND, REQUEST_KIND_HEADER } from '../wire-protocol/wire/requestKind.js'
import { isTelefuncRequest, isWebSocketUpgrade, toResponse } from './shared.js'

// Lets `provideTelefuncContext(context, fn)` reach code that runs after an `await`.
registerAsyncStorage(AsyncLocalStorage)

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

interface Telefunc<T extends Telefunctions<T> = Telefunctions> extends TelefuncServe {}
class Telefunc<T extends Telefunctions<T> = Telefunctions> {
  constructor(options?: TelefunctionsOption<T>) {
    return telefunc(options)
  }
}

function telefunc<T extends Telefunctions<T>>(options: TelefunctionsOption<T> = {}): TelefuncServe {
  configureTelefunctions(options)
  const { telefunctions } = options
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
        if (!(await configReady())) return new Response(null, { status: 500 })
        const { transports } = getServerConfig().channel
        if (!transports.includes(CHANNEL_TRANSPORT.WS)) return new Response(null, { status: 400 })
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
