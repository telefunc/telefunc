import { expect, onTestFinished, test } from 'vitest'
import { once } from 'node:events'
import { createServer, request } from 'node:http'
import type { AddressInfo } from 'node:net'
import { config } from '../node/server/index.js'
import { Telefunc } from './node.js'

test('keeps running when a client resets the WebSocket upgrade it refuses', async () => {
  const uncaught: unknown[] = []
  const onUncaught = (err: unknown) => void uncaught.push(err)
  process.on('uncaughtException', onUncaught)
  onTestFinished(() => void process.off('uncaughtException', onUncaught))
  config.channel = { transports: ['sse'] }
  const server = createServer()
  new Telefunc().installWebSocket(server)
  server.listen(0, '127.0.0.1')
  await once(server, 'listening')
  onTestFinished(() => void server.close())
  const { port } = server.address() as AddressInfo
  const headers = { connection: 'Upgrade', upgrade: 'websocket' }
  const upgrade = request({ host: '127.0.0.1', port, path: '/_telefunc?_telefunc=ws', headers })
  upgrade.on('error', () => {}).end(() => upgrade.socket?.resetAndDestroy())
  const [socket] = await once(server, 'connection')
  await new Promise<void>((resolve) => socket.once('close', () => resolve()))
  expect(uncaught).toEqual([])
})
