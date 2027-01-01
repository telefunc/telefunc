export { Telefunc }

import crossws from 'crossws/adapters/deno'
import { serve, type ServeContext } from '../node/server/telefunc.js'
import { bindTelefunctions, type Telefunctions } from '../node/server/runTelefunc/telefunctions.js'
import type { Client } from '../client/createClient.js'
import { STATUS_CODE_WIRE_VERSION } from '../wire-protocol/constants.js'
import { getTelefuncChannelOptions } from '../wire-protocol/channel/server/ws.js'
import { acceptsWebSocket, isTelefuncRequest, isWebSocketUpgrade, toResponse } from './shared.js'
import { denoHooks, terminateDenoPeer } from '../workarounds/crosswsDeno.js'

type DenoWs = ReturnType<typeof crossws>
type DenoInfo = Parameters<DenoWs['handleUpgrade']>[1]

type ServeInput = {
  request: Request
  info: DenoInfo
  context?: ServeContext
}

interface TelefuncServe {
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
  const { hooks, ...options } = getTelefuncChannelOptions({
    terminate: terminateDenoPeer,
    copiesOnSend: true,
  })
  const ws = crossws({ ...options, hooks: denoHooks(hooks) })

  return {
    async serve({ request, info, context }: ServeInput): Promise<Response | undefined> {
      if (!isTelefuncRequest(request)) return undefined
      if (isWebSocketUpgrade(request)) {
        if (!acceptsWebSocket()) return new Response(null, { status: 400 })
        return ws.handleUpgrade(request, info) as Response | Promise<Response>
      }

      const httpResponse = await serve({ request, context, telefunctions })
      // Deno closes a socket with an unread upload before the sender sees the 409. Drain a fixed-length
      // upload after refusing it. A streaming POST may need its answer before it can end.
      if (httpResponse.statusCode === STATUS_CODE_WIRE_VERSION && request.headers.has('content-length')) {
        await request.body?.pipeTo(new WritableStream()).catch(() => {})
      }
      return toResponse(httpResponse)
    },
  }
}
