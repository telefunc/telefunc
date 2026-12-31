// Next.js closes upgrades that match a route, and ws rejects those outside its path. Neither may see Telefunc's.
// TODO: remove once Node supports per-listener upgrade negotiation (https://github.com/nodejs/node/issues/6339).
export { handleTelefuncUpgrades }
export type { HttpServer }

import type { EventEmitter } from 'node:events'
import type { IncomingMessage, Server } from 'node:http'
import type { Http2SecureServer, Http2Server } from 'node:http2'
import type { Duplex } from 'node:stream'
import { getViteDevServer } from '../node/server/globalContext.js'
import { refuseUpgrade } from '../serve/refuseUpgrade.js'
import { hasProp } from '../utils/hasProp.js'
import { isTelefuncWebSocketUrl } from '../wire-protocol/wire/requestKind.js'

type HttpServer = Server | Http2Server | Http2SecureServer

function handleTelefuncUpgrades(
  server: HttpServer,
  onUpgrade: (req: IncomingMessage, socket: Duplex, head: Buffer) => void,
): void {
  const proxies = getViteWebSocketProxies(server)
  const events: EventEmitter = server
  const { emit } = events
  events.emit = function (event, ...args) {
    if (event !== 'upgrade') return emit.call(this, event, ...args)
    const [req, socket, head] = args
    if (!isTelefuncWebSocketUrl(req.url ?? '')) return emit.call(this, event, ...args)
    if (proxies?.some((matches) => matches(req.url))) return emit.call(this, event, ...args)
    onUpgrade(req, socket, head)
    return true
  }

  // Node destroys an upgrade before emit() if there is no listener, even with shouldUpgradeCallback.
  const refuseUnclaimed = (_req: IncomingMessage, socket: Duplex) => {
    if (!hasOtherListener()) refuseUpgrade(socket, '404 Not Found')
  }
  const hasOtherListener = () => server.listeners('upgrade').some((listener) => listener !== refuseUnclaimed)
  server.on('upgrade', refuseUnclaimed)
  if (!hasProp(server, 'shouldUpgradeCallback', 'function')) return
  const own = server.shouldUpgradeCallback
  server.shouldUpgradeCallback = (req: IncomingMessage) => {
    if (!hasOtherListener() && !isTelefuncWebSocketUrl(req.url ?? '')) return false
    return own.call(server, req)
  }
}

// Vite matches the original URL before it rewrites the path for the backend.
function getViteWebSocketProxies(server: HttpServer) {
  const vite = getViteDevServer()
  if (vite?.httpServer === server && vite.config.server.proxy) {
    return Object.entries(vite.config.server.proxy)
      .filter(([, options]) => {
        if (typeof options === 'string') options = { target: options }
        const target = options.target?.toString()
        return options.ws || target?.startsWith('ws:') || target?.startsWith('wss:')
      })
      .map(([key]) => createProxyMatcher(key))
  }
}

function createProxyMatcher(key: string) {
  if (key.startsWith('^')) {
    const pattern = new RegExp(key)
    return (url: string) => pattern.test(url)
  }
  return (url: string) => url.startsWith(key)
}
