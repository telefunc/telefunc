export { Telefunc }

import crossws from 'crossws/adapters/node'
import { TLSSocket } from 'node:tls'
import { serve as serveTelefunc, serveNode, type ServeContext } from '../node/server/telefunc.js'
import { bindTelefunctions, type Telefunctions } from '../node/server/runTelefunc/telefunctions.js'
import type { Client } from '../client/createClient.js'
import { getMaxFrameBytes } from '../node/server/serverConfig.js'
import { getTelefuncChannelOptions } from '../wire-protocol/channel/server/ws.js'
import { getGlobalObject } from '../utils/getGlobalObject.js'
import { readRequestUrl } from '../utils/readRequestUrl.js'
import { isTelefuncWebSocketUrl } from '../wire-protocol/wire/requestKind.js'
import { normalizeHeaders } from '../utils/createNodeHttpRequest.js'
import { assert, assertUsage } from '../utils/assert.js'
import {
  rejectUnclaimedUpgrade,
  upgradeOthersOnlyForTheirListeners,
  type HttpServer,
} from '../workarounds/nodeShouldUpgradeCallback.js'
import { normalizeCrosswsUpgradeUrl } from '../workarounds/crosswsNode.js'
import { prepareWebSocketUpgrade, isTelefuncRequest, toResponse } from './shared.js'
import { STATUS_CODES, type IncomingMessage, type ServerResponse } from 'node:http'
import type { Duplex } from 'node:stream'
import type { Peer } from 'crossws'

declare module 'crossws' {
  interface PeerContext {
    socket?: Duplex
  }
}

type HttpServerOrWrapper = HttpServer | { node?: { server?: HttpServer } }
type NodeRequest = IncomingMessage & { originalUrl?: string }

type ServeInputNode<Req extends NodeRequest, Res extends ServerResponse> = {
  req: Req
  res: Res
  context?: ServeContext
}

type ServeInputRequest = {
  request: Request
  context?: ServeContext
}

type ServeInput<Req extends NodeRequest, Res extends ServerResponse> = ServeInputNode<Req, Res> | ServeInputRequest

interface TelefuncServe<Req extends NodeRequest, Res extends ServerResponse> {
  installWebSocket(server: HttpServerOrWrapper): void
  serve(input: ServeInputNode<Req, Res>): Promise<boolean>
  serve(input: ServeInputRequest): Promise<Response | undefined>
}

type TelefuncOptions<T extends Telefunctions<T>> = {
  /** Telefunctions to serve besides the `.telefunc.js` files: a call that names no file runs one of them. */
  telefunctions?: T
  /** A `createClient()` client whose calls run `telefunctions` in this process, see https://telefunc.com/createClient#server-side-rendering */
  client?: Client<NoInfer<T>>
}

const globalObject = getGlobalObject('serve/node.ts', {
  registeredServers: new WeakSet<HttpServer>(),
  sockets: new WeakMap<Request, Duplex>(),
  ws: undefined as { adapter: ReturnType<typeof crossws>; maxPayload: number } | undefined,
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
  constructor(options?: TelefuncOptions<T>) {
    return telefunc<Req, Res, T>(options)
  }
}

function telefunc<Req extends NodeRequest, Res extends ServerResponse, T extends Telefunctions<T>>({
  telefunctions,
  client,
}: TelefuncOptions<T> = {}): TelefuncServe<Req, Res> {
  bindTelefunctions({ telefunctions, client })
  async function serve(input: ServeInputNode<Req, Res>): Promise<boolean>
  async function serve(input: ServeInputRequest): Promise<Response | undefined>
  async function serve(input: ServeInput<Req, Res>): Promise<boolean | Response | undefined> {
    if (!('req' in input)) {
      if (!isTelefuncRequest(input.request)) return undefined
      const { request, context } = input
      const httpResponse = await serveTelefunc({ request, context, telefunctions })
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
  const channelOptions = getTelefuncChannelOptions({
    upgrade: (request) => ({ context: { socket: globalObject.sockets.get(request) } }),
    send: sendInTaskWrite,
  })
  const onUpgrade = async (req: IncomingMessage, socket: Duplex, head: Buffer) => {
    const url = readRequestUrl(req.url ?? '')
    if (!url || !isTelefuncWebSocketUrl(url.href)) {
      rejectUnclaimedUpgrade(httpServer, socket)
      return
    }
    // Node removed its own 'error' listener before emitting 'upgrade': a client reset during the wait would crash.
    const onError = () => socket.destroy()
    socket.on('error', onError)
    const refusal = await prepareWebSocketUpgrade()
    if (refusal !== null) {
      socket.once('finish', socket.destroy)
      socket.end(`HTTP/1.1 ${refusal} ${STATUS_CODES[refusal]}\r\nConnection: close\r\nContent-Length: 0\r\n\r\n`)
      return
    }
    socket.off('error', onError)
    if (req.socket instanceof TLSSocket) url.protocol = 'https:'
    const request = new Request(url, { headers: normalizeHeaders(req.headers) })
    globalObject.sockets.set(request, socket)
    normalizeCrosswsUpgradeUrl(req, url)
    void getWebSocketAdapter(channelOptions).handleUpgrade(req, socket, head, request)
  }
  httpServer.on('upgrade', onUpgrade)
  upgradeOthersOnlyForTheirListeners(httpServer, onUpgrade, (req) => isTelefuncWebSocketUrl(req.url ?? ''))
  globalObject.registeredServers.add(httpServer)
}

/** The adapter whose `ws` server closes a socket on a message over `config.maxPayloadSize` before reading it. Got at each
 *  upgrade, as the app may set the config after its server started. */
function getWebSocketAdapter(channelOptions: ReturnType<typeof getTelefuncChannelOptions>) {
  const maxPayload = getMaxFrameBytes()
  if (globalObject.ws?.maxPayload !== maxPayload) {
    const adapter = crossws({ ...channelOptions, serverOptions: { maxPayload } })
    globalObject.ws = { adapter, maxPayload }
  }
  return globalObject.ws.adapter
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
