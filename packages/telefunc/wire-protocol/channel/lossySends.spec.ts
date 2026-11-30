// A page's lossy sends over a real server: the values its server takes, and the batch POSTs that carry them.

import { afterAll, beforeAll, expect, test, vi } from 'vitest'
import { createServer, type IncomingMessage, type Server, type ServerResponse } from 'node:http'
import { Telefunc } from '../../serve/node.js'
import { config as serverConfig } from '../../node/server/serverConfig.js'
import { ServerChannel } from './server/ServerChannel.js'
import { ClientChannel } from './client/ClientChannel.js'
import { getChannelMux } from './server/ChannelMux.js'

serverConfig.channel = { transports: ['sse', 'ws'] }

/** The page's batch POSTs: their sizes, and the limit past which the server refuses one as too large. */
const posts = { sizes: [] as number[], tooLargePast: Number.POSITIVE_INFINITY }

let server: Server
let port: number
beforeAll(async () => {
  const telefunc = new Telefunc()
  server = createServer((req: IncomingMessage, res: ServerResponse) => {
    if (req.method !== 'POST') return void telefunc.serve({ req, res })
    // The streaming upload is refused, so the page sends in batch POSTs.
    if (req.headers['transfer-encoding'] === 'chunked') return void res.writeHead(200).end('batch')
    const size = Number(req.headers['content-length'])
    if (size > posts.tooLargePast) return void res.writeHead(413, { 'retry-after': '3' }).end()
    posts.sizes.push(size)
    void telefunc.serve({ req, res })
  })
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

/** A server channel that records the first four bytes of each binary value as a number, and a page channel to it. */
async function open(transport: 'sse' | 'ws', listener?: (value: number) => Promise<void> | void) {
  const serverChannel = new ServerChannel()
  getChannelMux().registerChannel(serverChannel)
  const received: number[] = []
  serverChannel.listenBinary((data: Uint8Array) => {
    const value = new DataView(data.buffer, data.byteOffset).getUint32(0)
    received.push(value)
    return listener?.(value)
  })
  const channel = new ClientChannel({
    channelId: serverChannel.id,
    connection: { telefuncUrl: `http://127.0.0.1:${port}/_telefunc`, transports: [transport] },
  })
  await channel.opened
  posts.sizes = []
  return { channel, received }
}

function valueOf(value: number, bytes: number): Uint8Array {
  const data = new Uint8Array(bytes)
  new DataView(data.buffer).setUint32(0, value)
  return data
}

test('a healthy batched page sends 400 lossy values of 4 KiB in order, in POSTs that grow past 64 KiB', async () => {
  const { channel, received } = await open('sse')
  for (let value = 0; value < 400; value++) void channel.sendBinary(valueOf(value, 4096), { lossy: true })
  await vi.waitFor(() => expect(received.at(-1)).toBe(399), { timeout: 10_000 })
  expect(received).toEqual(Array.from({ length: 400 }, (_, value) => value))
  // Each POST asks behind its last value, so the next one isn't held back by what the window still counts in flight.
  expect(posts.sizes.length).toBeLessThanOrEqual(10)
  expect(Math.max(...posts.sizes)).toBeGreaterThan(64 * 1024)
  channel.abort()
})

test('a lossy send after a POST refused as too large and retried goes on', { timeout: 15_000 }, async () => {
  posts.tooLargePast = 28 * 1024
  try {
    const { channel, received } = await open('sse')
    for (let value = 1; value <= 6; value++) void channel.sendBinary(valueOf(value, 12_000), { lossy: true })
    await vi.waitFor(() => expect(received.at(-1)).toBe(6), { timeout: 8_000 })
    void channel.sendBinary(valueOf(7, 12_000), { lossy: true })
    await vi.waitFor(() => expect(received.at(-1)).toBe(7), { timeout: 2_000 })
    channel.abort()
  } finally {
    posts.tooLargePast = Number.POSITIVE_INFINITY
  }
})

for (const transport of ['sse', 'ws'] as const) {
  test(`over ${transport}, a page out of credit for its server keeps only its newest lossy value`, async () => {
    let release = () => {}
    const held = new Promise<void>((resolve) => (release = resolve))
    const { channel, received } = await open(transport, (value) => (value === 1 ? held : undefined))
    void channel.sendBinary(valueOf(1, 10 * 1024 * 1024), { lossy: true })
    await vi.waitFor(() => expect(received).toEqual([1]), { timeout: 5_000 })
    for (let value = 2; value <= 11; value++) void channel.sendBinary(valueOf(value, 64), { lossy: true })
    await new Promise((resolve) => setTimeout(resolve, 300))
    release()
    await vi.waitFor(() => expect(received.at(-1)).toBe(11), { timeout: 5_000 })
    await new Promise((resolve) => setTimeout(resolve, 200))
    expect(received).toEqual([1, 11])
    channel.abort()
  })
}
