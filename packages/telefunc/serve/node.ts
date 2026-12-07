export { Telefunc }

import crossws from 'crossws/adapters/node'
import { TLSSocket } from 'node:tls'
import { AsyncLocalStorage } from 'node:async_hooks'
import { serve as serveTelefunc, serveNode } from '../node/server/telefunc.js'
import { registerAsyncStorage } from '../node/server/context/context.js'
import type { Telefunc as TelefuncNamespace } from '../node/server/context/getContext.js'
import { getServerConfig } from '../node/server/serverConfig.js'
import { configReady } from '../node/server/runTelefunc/viteCatalog.js'
import {
  configureTelefunctions,
  type Telefunctions,
  type TelefunctionsOption,
} from '../node/server/runTelefunc/valueCatalog.js'
import { getTelefuncChannelOptions } from '../wire-protocol/channel/server/ws.js'
import { CHANNEL_TRANSPORT } from '../wire-protocol/constants.js'
import { getGlobalObject } from '../utils/getGlobalObject.js'
import { readRequestUrl } from '../utils/getUrlPathname.js'
import { isTelefuncWebSocketUrl } from '../wire-protocol/wire/requestKind.js'
import { normalizeHeaders } from '../utils/createNodeHttpRequest.js'
import { assert, assertUsage } from '../utils/assert.js'
import { rejectUnclaimedUpgrade, upgradeOthersOnlyForTheirListeners } from '../workarounds/nodeShouldUpgradeCallback.js'
import { normalizeCrosswsUpgradeUrl } from '../workarounds/crosswsNode.js'
import { isTelefuncRequest, toResponse } from './shared.js'
import type { IncomingMessage, Server, ServerResponse } from 'node:http'
import type { Http2SecureServer } from 'node:http2'
import type { Duplex } from 'node:stream'
import type { Peer } from 'crossws'

// Lets `provideTelefuncContext(context, fn)` reach code that runs after an `await`.
registerAsyncStorage(AsyncLocalStorage)

declare module 'crossws' {
  interface PeerContext {
    socket?: Duplex
  }
}

type HttpServer = Server | Http2SecureServer

type HttpServerOrWrapper = HttpServer | { node?: { server?: HttpServer } }
type NodeRequest = IncomingMessage & { originalUrl?: string }

type ServeInputNode<Req extends NodeRequest, Res extends ServerResponse> = {
  req: Req
  res: Res
  context?: TelefuncNamespace.Context
}

type ServeInputRequest = {
  request: Request
  context?: TelefuncNamespace.Context
}

type ServeInput<Req extends NodeRequest, Res extends ServerResponse> = ServeInputNode<Req, Res> | ServeInputRequest

interface TelefuncServe<Req extends NodeRequest, Res extends ServerResponse> {
  installWebSocket(server: HttpServerOrWrapper): void
  serve(input: ServeInputNode<Req, Res>): Promise<boolean>
  serve(input: ServeInputRequest): Promise<Response | undefined>
}

const globalObject = getGlobalObject('serve/node.ts', {
  registeredServers: new WeakSet<HttpServer>(),
  sockets: new WeakMap<Request, Duplex>(),
  ws: undefined as ReturnType<typeof crossws> | undefined,
})

interface Telefunc<
  Req extends NodeRequest = NodeRequest,
  Res extends ServerResponse = ServerResponse,
  T extends Telefunctions<T> = Telefunctions,
> extends TelefuncServe<Req, Res> {}
class Telefunc<
  Req extends NodeRequest = NodeRequest,
  Res extends ServerResponse = ServerResponse,
  T extends Telefunctions<T> = Telefunctions,
> {
  constructor(options?: TelefunctionsOption<T>) {
    return telefunc<Req, Res, T>(options)
  }
}

function telefunc<Req extends NodeRequest, Res extends ServerResponse, T extends Telefunctions<T>>(
  options: TelefunctionsOption<T> = {},
): TelefuncServe<Req, Res> {
  configureTelefunctions(options)
  const { telefunctions } = options

  async function serve(input: ServeInputNode<Req, Res>): Promise<boolean>
  async function serve(input: ServeInputRequest): Promise<Response | undefined>
  async function serve(input: ServeInput<Req, Res>): Promise<boolean | Response | undefined> {
    if (!('req' in input)) {
      if (!isTelefuncRequest(input.request)) return undefined
      const { request, context } = input
      const httpResponse = await serveTelefunc(
        context ? { request, context, telefunctions } : { request, telefunctions },
      )
      return toResponse(httpResponse)
    }

    const { req, res, context } = input
    const server = (req.socket as NodeRequest['socket'] & { server?: HttpServer }).server
    if (server) installWebSocket(server)
    return serveNode(req, res, { context, telefunctions })
  }

  return { installWebSocket, serve }
}

function installWebSocket(server: HttpServerOrWrapper): void {
  const httpServer = (server as { node?: { server?: HttpServer } })?.node?.server ?? (server as HttpServer)
  assertUsage(
    typeof httpServer?.on === 'function',
    'installWebSocket() received an unsupported server object. Pass a Node.js `http.Server` or a srvx-compatible wrapper.',
  )
  if (globalObject.registeredServers.has(httpServer)) return
  const ws = (globalObject.ws ??= crossws(
    getTelefuncChannelOptions({
      upgrade: (request) => ({ context: { socket: globalObject.sockets.get(request) } }),
      send: sendInTaskWrite,
    }),
  ))
  const onUpgrade = async (req: IncomingMessage, socket: Duplex, head: Buffer) => {
    const url = readRequestUrl(req.url ?? '')
    if (!url || !isTelefuncWebSocketUrl(url.href)) {
      rejectUnclaimedUpgrade(httpServer, socket)
      return
    }
    if (!(await configReady())) {
      socket.once('finish', socket.destroy)
      socket.end('HTTP/1.1 500 Internal Server Error\r\nConnection: close\r\nContent-Length: 0\r\n\r\n')
      return
    }
    if (!getServerConfig().channel.transports.includes(CHANNEL_TRANSPORT.WS)) {
      socket.once('finish', socket.destroy)
      socket.end('HTTP/1.1 400 Bad Request\r\nConnection: close\r\nContent-Length: 0\r\n\r\n')
      return
    }
    if (req.socket instanceof TLSSocket) url.protocol = 'https:'
    const request = new Request(url, { headers: normalizeHeaders(req.headers) })
    globalObject.sockets.set(request, socket)
    normalizeCrosswsUpgradeUrl(req, url)
    void ws.handleUpgrade(req, socket, head, request)
  }
  // First: Node removes an app's `once('upgrade')` listener before calling it, so later it wouldn't be counted.
  // vike-node's dev server is a stub with `on()` alone.
  if (typeof httpServer.prependListener === 'function') httpServer.prependListener('upgrade', onUpgrade)
  else httpServer.on('upgrade', onUpgrade)
  upgradeOthersOnlyForTheirListeners(httpServer, onUpgrade, (req) => isTelefuncWebSocketUrl(req.url ?? ''))
  globalObject.registeredServers.add(httpServer)
}

/** Sends `frame` in one write with the task's other frames, up to the socket's mark: written alone, each frame costs a
 *  syscall while the socket has room. Past the mark it goes at once, or the page would wait for the whole task. */
function sendInTaskWrite(peer: Peer, frame: Uint8Array<ArrayBuffer>): void {
  const { socket } = peer.context
  assert(socket)
  if (!socket.writableCorked) {
    socket.cork()
    process.nextTick(() => socket.uncork())
  }
  peer.send(frame)
  if (socket.writableLength >= socket.writableHighWaterMark) socket.uncork()
}
