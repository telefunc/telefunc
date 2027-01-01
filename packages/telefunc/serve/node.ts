export { Telefunc }

// The default export throws on Bun and Deno, whose `node:http` it works with too.
import { _nodeAdapter, type NodeAdapter } from 'crossws/adapters/node'
import { subscribe } from 'node:diagnostics_channel'
import { TLSSocket } from 'node:tls'
import { nodeAdapter, serve as serveTelefunc, serveNode, type ServeContext } from '../node/server/telefunc.js'
import { bindTelefunctions, type Telefunctions } from '../node/server/runTelefunc/telefunctions.js'
import type { Client } from '../client/createClient.js'
import { getMaxFrameBytes } from '../node/server/serverConfig.js'
import { getTelefuncChannelOptions } from '../wire-protocol/channel/server/ws.js'
import { getGlobalObject } from '../utils/getGlobalObject.js'
import { readRequestUrl } from '../utils/readRequestUrl.js'
import {
  REQUEST_KIND_HEADER,
  isTelefuncHttpRequest,
  isTelefuncWebSocketUrl,
} from '../wire-protocol/wire/requestKind.js'
import { normalizeHeaders } from '../utils/createNodeHttpRequest.js'
import { assert, assertUsage } from '../utils/assert.js'
import { handleTelefuncUpgrades, type HttpServer } from '../workarounds/nodeShouldUpgradeCallback.js'
import { normalizeCrosswsUpgradeUrl } from '../workarounds/crosswsNode.js'
import { refuseUpgrade } from './refuseUpgrade.js'
import { acceptsWebSocket, isTelefuncRequest, toResponse } from './shared.js'
import type { IncomingMessage, ServerResponse } from 'node:http'
import type { IncomingHttpHeaders, ServerHttp2Session, ServerHttp2Stream } from 'node:http2'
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

const globalObject = getGlobalObject<{
  registeredServers: WeakSet<HttpServer>
  candidates: Set<HttpServer>
  sockets: WeakMap<Request, Duplex>
  ws?: { adapter: NodeAdapter; maxPayload: number }
}>('serve/node.ts', () => {
  installWebSocketOnFirstCall()
  return { registeredServers: new WeakSet(), candidates: new Set(), sockets: new WeakMap() }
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
    return serveNode(req, res, { context, telefunctions })
  }

  return { installWebSocket, serve }
}

// A framework creates the server without handing it to the app, so the first call shows which server it is.
function installWebSocketOnFirstCall(): void {
  // A proxy sees the same calls, but never answers one.
  nodeAdapter.onFirstCall = () => {
    nodeAdapter.onFirstCall = undefined
    globalObject.candidates.forEach(installWebSocket)
    globalObject.candidates.clear()
  }
  const onHttp1 = (message: unknown) => {
    const { request, server } = message as { request: IncomingMessage; server: HttpServer }
    installWebSocketOnCall(server, request.method, request.url, request.headers)
  }
  subscribe('http.server.request.start', onHttp1)
  // Next.js loads this module only once the first call has started.
  subscribe('http.server.response.finish', onHttp1)
  subscribe('http2.server.stream.start', (message) => {
    const { stream, headers } = message as { stream: ServerHttp2Stream; headers: IncomingHttpHeaders }
    const { server } = stream.session as ServerHttp2Session
    installWebSocketOnCall(server, headers[':method'], headers[':path'], headers)
  })
}

function installWebSocketOnCall(server: HttpServer, method = '', url = '', headers: IncomingHttpHeaders): void {
  if (globalObject.registeredServers.has(server)) return
  if (method !== 'POST' && !url.includes('?')) return
  const isCall = isTelefuncHttpRequest(url, REQUEST_KIND_HEADER in headers)
  if (isCall && nodeAdapter.onFirstCall) {
    const { candidates } = globalObject
    if (candidates.has(server)) return
    candidates.add(server)
    server.once('close', () => candidates.delete(server))
    return
  }
  // A page can reconnect after a restart before the first call.
  if (isCall || isTelefuncWebSocketUrl(url)) installWebSocket(server)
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
  handleTelefuncUpgrades(httpServer, (req, socket, head) => {
    const url = readRequestUrl(req.url ?? '')
    assert(url)
    if (!acceptsWebSocket()) return refuseUpgrade(socket, '400 Bad Request')
    if (req.socket instanceof TLSSocket) url.protocol = 'https:'
    const request = new Request(url, { headers: normalizeHeaders(req.headers) })
    globalObject.sockets.set(request, socket)
    normalizeCrosswsUpgradeUrl(req, url)
    void getWebSocketAdapter(channelOptions).handleUpgrade(req, socket, head, request)
  })
  globalObject.registeredServers.add(httpServer)
}

/** The adapter whose `ws` server closes a socket on a message over `config.maxPayloadSize` before reading it. Got at each
 *  upgrade, as the app may set the config after its server started. */
function getWebSocketAdapter(channelOptions: ReturnType<typeof getTelefuncChannelOptions>) {
  const maxPayload = getMaxFrameBytes()
  if (globalObject.ws?.maxPayload !== maxPayload) {
    const adapter = _nodeAdapter({ ...channelOptions, serverOptions: { maxPayload } })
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
