// Workaround: Node 22.21, 24.9 and later upgrade a request with `Upgrade` only where `shouldUpgradeCallback` says so,
// and the server's own default says so wherever it has an `upgrade` listener (`listenerCount('upgrade') > 0`). Without
// Telefunc's callback in front of it, Telefunc's listener makes the server upgrade every request with `Upgrade`, and an
// app's own route that answers them as plain HTTP breaks.
// TODO: remove once Node supports per-listener upgrade negotiation (https://github.com/nodejs/node/issues/6339; see https://github.com/nodejs/node/pull/59824).
export { rejectUnclaimedUpgrade, upgradeOthersOnlyForTheirListeners }
export type { HttpServer }

import type { IncomingMessage, Server } from 'node:http'
import type { Http2SecureServer, Http2Server } from 'node:http2'
import type { Duplex } from 'node:stream'
import { hasProp } from '../utils/hasProp.js'

type HttpServer = Server | Http2Server | Http2SecureServer

/** Puts Telefunc's `shouldUpgradeCallback` in front of the server's own, where Node reads one: it upgrades Telefunc's
 *  handshake (`isTelefuncs`) where the server's own callback allows it. On every other request the callback sees a
 *  `listenerCount` without Telefunc's `listener`. */
function upgradeOthersOnlyForTheirListeners(
  server: HttpServer,
  listener: (...args: never[]) => void,
  isTelefuncs: (req: IncomingMessage) => boolean,
): void {
  if (!hasProp(server, 'shouldUpgradeCallback', 'function')) return
  const own = server.shouldUpgradeCallback
  server.shouldUpgradeCallback = (req: IncomingMessage) => {
    if (isTelefuncs(req)) return Boolean(own.call(server, req))
    const before = Object.getOwnPropertyDescriptor(server, 'listenerCount')
    const count = server.listenerCount
    const withoutTelefunc = (...args: [event: string | symbol, listener?: (...args: never[]) => void]) => {
      const [event, counted] = args
      if (event !== 'upgrade' || (counted !== undefined && counted !== listener)) return count.call(server, ...args)
      if (counted === listener) return 0
      return count.call(server, 'upgrade') - count.call(server, 'upgrade', listener)
    }
    Object.defineProperty(server, 'listenerCount', { value: withoutTelefunc, configurable: true, writable: true })
    try {
      return Boolean(own.call(server, req))
    } finally {
      if (before === undefined) Reflect.deleteProperty(server, 'listenerCount')
      else Object.defineProperty(server, 'listenerCount', before)
    }
  }
}

/** Older Node versions emit 'upgrade' for every Upgrade request once a listener is installed. */
function rejectUnclaimedUpgrade(server: HttpServer, socket: Duplex): void {
  if (server.listenerCount('upgrade') !== 1) return
  socket.once('finish', socket.destroy)
  socket.end('HTTP/1.1 404 Not Found\r\nConnection: close\r\nContent-Length: 0\r\n\r\n')
}
