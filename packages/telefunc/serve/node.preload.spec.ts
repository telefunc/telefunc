import { expect, test } from 'vitest'
import { once } from 'node:events'
import { createServer, request, Server, type IncomingMessage, type ServerOptions } from 'node:http'
import { hasProp } from '../utils/hasProp.js'
import { config } from '../node/server/serverConfig.js'
import { WIRE_VERSION } from '../wire-protocol/constants.js'
import { Telefunc } from './node.js'

// Its own file, so its own process: the build's entry loads once per process.
let loadEntry = () => {}
globalThis.__TELEFUNC__IS_BUNDLED = true
globalThis.__TELEFUNC__DYNAMIC_IMPORT = () => new Promise((resolve) => (loadEntry = () => resolve({})))

test.skipIf(!hasProp(new Server(), 'shouldUpgradeCallback', 'function'))(
  'while the build’s entry loads, the app answers its own route and the first WebSocket opens at the built URL',
  async () => {
    let wsReachedServer = () => {}
    const options: ServerOptions & { shouldUpgradeCallback: (req: IncomingMessage) => boolean } = {
      shouldUpgradeCallback: (req) => {
        if (req.headers.upgrade === 'websocket') wsReachedServer()
        return server.listenerCount('upgrade') > 0
      },
    }
    const server = createServer(options, (_req, res) => res.end('app response'))
    new Telefunc().installWebSocket(server)
    server.listen(0, '127.0.0.1')
    await once(server, 'listening')
    const address = server.address()
    if (address === null || typeof address === 'string') throw new Error('no port')
    for (const upgrade of ['h2c', 'websocket']) {
      const status = await new Promise<number | undefined>((resolve, reject) =>
        request(`http://127.0.0.1:${address.port}/status`, { headers: { connection: 'upgrade', upgrade } })
          .once('response', (response) => resolve(response.resume().statusCode))
          .once('error', reject)
          .end(),
      )
      expect(status).toBe(200)
    }
    const ws = new WebSocket(`ws://127.0.0.1:${address.port}/api/_telefunc?wire=${WIRE_VERSION}`)
    await new Promise<void>((resolve) => (wsReachedServer = resolve))
    config.telefuncUrl = '/api/_telefunc'
    loadEntry()
    expect(
      await new Promise((resolve) => {
        ws.onopen = () => resolve('open')
        ws.onerror = () => resolve('error')
      }),
    ).toBe('open')
    ws.close()
    server.closeAllConnections()
    server.close()
  },
)
