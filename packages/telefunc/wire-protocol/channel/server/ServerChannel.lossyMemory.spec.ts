// A server's lossy send to a page out of credit, with nothing waiting in its mailbox: it replaces nothing, so it holds
// its own bytes against the channel's cap. Its own file, as the server reads `config.channel` once.

import { afterAll, beforeAll, expect, test, vi } from 'vitest'
import { createServer, type Server } from 'node:http'
import { Telefunc } from '../../../serve/node.js'
import { config as serverConfig } from '../../../node/server/serverConfig.js'
import { ServerChannel } from './ServerChannel.js'
import { ClientChannel } from '../client/ClientChannel.js'
import { ServerBroadcast } from './ServerBroadcast.js'
import { ClientBroadcast } from '../client/ClientBroadcast.js'
import { getChannelMux } from './ChannelMux.js'
import { ChannelOverflowError } from '../channelErrors.js'

const MAX_CHANNEL_MEMORY = 4 * 1024 * 1024
serverConfig.channel = { transports: ['ws'], maxMemory: '1g', maxChannelMemory: MAX_CHANNEL_MEMORY }

let server: Server
let port: number
beforeAll(async () => {
  const telefunc = new Telefunc()
  server = createServer((req, res) => void telefunc.serve({ req, res }))
  telefunc.installWebSocket(server)
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve))
  const address = server.address()
  if (address === null || typeof address === 'string') throw new Error('no port')
  port = address.port
})
afterAll(() => {
  server.closeAllConnections()
  server.close()
})

test('a lossy send to a page out of credit, with nothing waiting, is refused one byte past the cap', async () => {
  const serverChannel = new ServerChannel()
  getChannelMux().registerChannel(serverChannel)
  const channel = new ClientChannel({
    channelId: serverChannel.id,
    connection: {
      telefuncUrl: `http://127.0.0.1:${port}/_telefunc`,
      transports: ['ws'],
      connectionKey: crypto.randomUUID(),
    },
  })
  // The page never finishes with what it gets, so it grants no more credit.
  let received = 0
  channel.listenBinary(() => {
    received++
    return new Promise<void>(() => {})
  })
  await channel.opened

  // A lossy send that goes at once leaves the mailbox empty; a reliable one past the 2 MiB window uses up the credit.
  void serverChannel.sendBinary(new Uint8Array(64), { lossy: true })
  await vi.waitFor(() => expect(received).toBe(1))
  serverChannel.sendBinary(new Uint8Array(2 * 1024 * 1024 + 1)).catch(() => {})
  expect(serverChannel['sendCredit'].isOutOfCredit()).toBe(true)
  expect(serverChannel['lossySends']?.hasValue()).toBe(false)

  // A lossy send holds its payload, its frame's 7-byte header and 512 B beyond.
  const fits = MAX_CHANNEL_MEMORY - serverChannel._memory.heldBytes - 7 - 512
  const past = serverChannel.sendBinary(new Uint8Array(fits + 1), { lossy: true })
  const within = serverChannel.sendBinary(new Uint8Array(fits), { lossy: true })
  await expect(past).rejects.toThrow(ChannelOverflowError)
  await expect(within).resolves.toBeUndefined()
  channel.abort()
})

test("a lossy broadcast's burst to its page stays within the channel's cap, keeping the newest", async () => {
  const key = crypto.randomUUID()
  const serverBroadcast = new ServerBroadcast({ key, lossy: true })
  getChannelMux().registerChannel(serverBroadcast)
  const page = new ClientBroadcast({
    channelId: serverBroadcast.id,
    key,
    connection: {
      telefuncUrl: `http://127.0.0.1:${port}/_telefunc`,
      transports: ['ws'],
      connectionKey: crypto.randomUUID(),
    },
  })
  const received: number[] = []
  page.subscribeBinary((data) => void received.push(data.byteLength))
  await page.opened
  await vi.waitFor(() => expect(serverBroadcast['publishes'].status).toBe('attached'))
  let held = 0
  for (let i = 1; i <= 40; i++) {
    void serverBroadcast.publishBinary(new Uint8Array(150 * 1024 + i)).catch(() => {})
    held = Math.max(held, serverBroadcast._memory.heldBytes)
  }
  expect(held).toBeLessThanOrEqual(MAX_CHANNEL_MEMORY)
  await vi.waitFor(() => expect(received.at(-1)).toBe(150 * 1024 + 40))
  page.abort()
})
