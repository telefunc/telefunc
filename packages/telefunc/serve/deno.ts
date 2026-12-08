export { Telefunc }

import crossws from 'crossws/adapters/deno'
import { serve } from '../node/server/telefunc.js'
import { bindTelefunctions, type Telefunctions } from '../node/server/runTelefunc/telefunctions.js'
import type { Client } from '../client/createClient.js'
import type { Telefunc as TelefuncNamespace } from '../node/server/context/getContext.js'
import { getTelefuncChannelOptions } from '../wire-protocol/channel/server/ws.js'
import { getUpgradeRefusal, isTelefuncRequest, isWebSocketUpgrade, toResponse } from './shared.js'
import { denoHooks, terminateDenoPeer } from '../workarounds/crosswsDeno.js'

type DenoWs = ReturnType<typeof crossws>
type DenoInfo = Parameters<DenoWs['handleUpgrade']>[1]

type ServeInput = {
  request: Request
  info: DenoInfo
  context?: TelefuncNamespace.Context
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
        const refusal = await getUpgradeRefusal()
        if (refusal !== null) return new Response(null, { status: refusal })
        return ws.handleUpgrade(request, info) as Response | Promise<Response>
      }

      const httpResponse = await serve({ request, context, telefunctions })
      return toResponse(httpResponse)
    },
  }
}
