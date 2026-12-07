export { Telefunc }

import crossws from 'crossws/adapters/deno'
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
import { CHANNEL_TRANSPORT } from '../wire-protocol/constants.js'
import { isTelefuncRequest, isWebSocketUpgrade, toResponse } from './shared.js'
import { denoHooks, terminateDenoPeer } from '../workarounds/crosswsDeno.js'

// Lets `provideTelefuncContext(context, fn)` reach code that runs after an `await`.
registerAsyncStorage(AsyncLocalStorage)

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

interface Telefunc<T extends Telefunctions<T> = Telefunctions> extends TelefuncServe {}
class Telefunc<T extends Telefunctions<T> = Telefunctions> {
  constructor(options?: TelefunctionsOption<T>) {
    return telefunc(options)
  }
}

function telefunc<T extends Telefunctions<T>>(options: TelefunctionsOption<T> = {}): TelefuncServe {
  configureTelefunctions(options)
  const { telefunctions } = options
  const { hooks, ...wsOptions } = getTelefuncChannelOptions({
    terminate: terminateDenoPeer,
    copiesOnSend: true,
  })
  const ws = crossws({ ...wsOptions, hooks: denoHooks(hooks) })

  return {
    async serve({ request, info, context }: ServeInput): Promise<Response | undefined> {
      if (!isTelefuncRequest(request)) return undefined
      if (isWebSocketUpgrade(request)) {
        if (!(await configReady())) return new Response(null, { status: 500 })
        const { transports } = getServerConfig().channel
        if (!transports.includes(CHANNEL_TRANSPORT.WS)) return new Response(null, { status: 400 })
        return ws.handleUpgrade(request, info) as Response | Promise<Response>
      }

      const httpResponse = await serve(context ? { request, context, telefunctions } : { request, telefunctions })
      return toResponse(httpResponse)
    },
  }
}
