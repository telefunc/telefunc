// What a server's WebSocket holds as copies counts on the server's ledger till its page's receipt frees it. Over a real
// Node server and page.

import { expect, test, vi } from 'vitest'
import { createServer } from 'node:http'
import { Telefunc } from '../../serve/node.js'
import { config as serverConfig } from '../../node/server/serverConfig.js'
import { ServerChannel } from '../channel/server/ServerChannel.js'
import { ClientChannel } from '../channel/client/ClientChannel.js'
import { WireLifecycle } from '../channel/client/WireLifecycle.js'
import { getChannelMux } from '../channel/server/ChannelMux.js'
import { channelMemory } from '../channel/server/channelMemory.js'

serverConfig.channel = { transports: ['ws'], pingInterval: 1000 }

test("a page that only sends over a WebSocket leaves no copy on the server's ledger, heartbeat after heartbeat", async () => {
  const telefunc = new Telefunc()
  const server = createServer((req, res) => void telefunc.serve({ req, res }))
  telefunc.installWebSocket(server)
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve))
  const address = server.address()
  if (address === null || typeof address === 'string') throw new Error('no port')
  const channel = new ServerChannel<string, string>()
  getChannelMux().registerChannel(channel)
  const page = new ClientChannel<string, string>({
    channelId: channel.id,
    connection: {
      telefuncUrl: `http://127.0.0.1:${address.port}/_telefunc`,
      transports: ['ws'],
      connectionKey: crypto.randomUUID(),
    },
  })
  const added = vi.spyOn(channelMemory, 'addWireCopies')
  const dropped = vi.spyOn(channelMemory, 'dropWireCopies')
  const pong = vi.spyOn(WireLifecycle.prototype, 'onTransportPong')
  let received = 0
  channel.listen(() => void received++)
  try {
    await Promise.all([channel.opened, page.opened])
    const held = () => sum(added.mock.calls) - sum(dropped.mock.calls)
    const before = held()
    // Each heartbeat's PONG goes with the RECEIPT for the value before it, in one message.
    for (let beat = 1; beat <= 3; beat++) {
      const pongs = pong.mock.calls.length
      await page.send('telemetry')
      await vi.waitFor(() => expect(pong.mock.calls.length).toBeGreaterThan(pongs), { timeout: 3000 })
      expect(received).toBe(beat)
      expect(held()).toBe(before)
    }
  } finally {
    added.mockRestore()
    dropped.mockRestore()
    pong.mockRestore()
    page.abort()
    channel.abort()
    server.closeAllConnections()
    server.close()
  }
}, 15_000)

function sum(calls: [bytes: number][]): number {
  let bytes = 0
  for (const [n] of calls) bytes += n
  return bytes
}
