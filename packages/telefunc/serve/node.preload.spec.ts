import { expect, onTestFinished, test } from 'vitest'
import { once } from 'node:events'
import { createServer, get, Server } from 'node:http'
import { hasProp } from '../utils/hasProp.js'
import { config } from '../node/server/serverConfig.js'
import { WS_CLOSE_WIRE_VERSION } from '../wire-protocol/constants.js'
import { Telefunc } from './node.js'

// Its own file, so its own process: the build's entry loads once per process.
const entry = Promise.withResolvers<Record<string, unknown>>()
globalThis.__TELEFUNC__IS_BUNDLED = true
globalThis.__TELEFUNC__DYNAMIC_IMPORT = () => entry.promise

test.skipIf(!hasProp(new Server(), 'shouldUpgradeCallback', 'function'))(
  'while the build’s entry loads, the app answers its own routes and the first WebSocket opens at the built URL',
  async () => {
    const server = createServer((_req, res) => res.end('app response'))
    onTestFinished(() => {
      entry.resolve({})
      server.closeAllConnections()
      server.close()
    })
    new Telefunc().installWebSocket(server)
    server.listen(0, '127.0.0.1')
    await once(server, 'listening')
    const address = server.address()
    if (address === null || typeof address === 'string') throw new Error('no port')

    const { port } = address
    for (const [path, upgrade] of [
      ['/status', 'h2c'],
      ['/status?wire=report', 'websocket'],
      ['/status?wire=1', 'websocket'],
      ['/status?session=abc&wire=report', 'websocket'],
    ]) {
      const req = get(`http://127.0.0.1:${port}${path}`, { headers: { connection: 'upgrade', upgrade } })
      const [response] = await once(req, 'response')
      expect(response.resume().statusCode).toBe(200)
    }

    const atServer = once(server, 'upgrade')
    const ws = new WebSocket(`ws://127.0.0.1:${port}/api/_telefunc?session=abc&wire=1`)
    const closed = once(ws, 'close')
    await atServer
    config.telefuncUrl = '/api/_telefunc'
    entry.resolve({})
    await once(ws, 'open')
    const [close] = await closed
    expect(close.code).toBe(WS_CLOSE_WIRE_VERSION)
  },
)
