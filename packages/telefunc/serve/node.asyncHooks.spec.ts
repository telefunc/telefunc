import { expect, test, vi } from 'vitest'
import { AsyncLocalStorage, executionAsyncId } from 'node:async_hooks'
import { once } from 'node:events'
import { createServer, get, IncomingMessage, Server, type ServerOptions } from 'node:http'
import { Socket } from 'node:net'
import { hasProp } from '../utils/hasProp.js'
import { serve as honoServe } from '@hono/node-server'
import { Hono } from 'hono'
import { Telefunc } from './node.js'
import { getChannelMux } from '../wire-protocol/channel/server/ChannelMux.js'
import { ServerChannel } from '../wire-protocol/channel/server/ServerChannel.js'
import { ClientChannel } from '../wire-protocol/channel/client/ClientChannel.js'
import { Session } from '../wire-protocol/channel/client/Session.js'
import { getContext } from '../node/server/context/getContext.js'

// Its own file, so its own process: on Node 22 the first `AsyncLocalStorage.run()` of a process turns on an async hook
// for the whole process, after which every promise of it gets an async id.

test("an app on `serve({ req, res })` that doesn't call `installWebSocket()` turns on no async hook: its promises get no async id", async () => {
  const telefunc = new Telefunc()
  const server = createServer(async (req, res) => {
    if (!(await telefunc.serve({ req, res }))) res.end('the app')
  })
  server.listen(0, '127.0.0.1')
  await once(server, 'listening')
  const address = server.address()
  if (address === null || typeof address === 'string') throw new Error('no port')
  // A route of the app's: its requests reach `serve()`, which takes the server's upgrades by itself.
  for (const _ of [1, 2]) {
    await new Promise<void>((resolve) =>
      get(`http://127.0.0.1:${address.port}/page`, (response) => response.resume().once('end', resolve)),
    )
  }
  server.close()
  await once(server, 'close')
  expect(await Promise.all([1, 2].map(() => Promise.resolve().then(() => executionAsyncId())))).toEqual([0, 0])
})

test('an app on `serve({ request })` that calls `installWebSocket()` turns on no async hook: its promises get no async id', async () => {
  const telefunc = new Telefunc()
  const app = new Hono()
  app.all('/_telefunc', async (c) => (await telefunc.serve({ request: c.req.raw })) ?? c.notFound())
  app.get('/page', (c) => c.text('the app'))
  const server = honoServe({ fetch: app.fetch, port: 0, hostname: '127.0.0.1' })
  if (!(server instanceof Server)) throw new Error('@hono/node-server made no `http.Server`')
  telefunc.installWebSocket(server)
  await once(server, 'listening')
  const address = server.address()
  if (address === null || typeof address === 'string') throw new Error('no port')
  // A route of the app's, then a page's channel over SSE: its requests reach `serve({ request })`.
  const page = await (await fetch(`http://127.0.0.1:${address.port}/page`)).text()
  expect(page).toBe('the app')
  const serverChannel = new ServerChannel<string, string>()
  serverChannel.listen((data) => `ack:${data}`)
  getChannelMux().registerChannel(serverChannel)
  const client = new ClientChannel<string, string>({
    channelId: serverChannel.id,
    connection: {
      telefuncUrl: `http://127.0.0.1:${address.port}/_telefunc`,
      transports: ['sse'],
      fetchImpl: globalThis.fetch.bind(globalThis),
      idleTimeout: 0,
      connectionKey: crypto.randomUUID(),
      session: new Session(false),
    },
  })
  expect(await client.send('page', { ack: true })).toBe('ack:page')
  await client.close()
  server.close()
  server.closeAllConnections()
  await once(server, 'close')
  expect(await Promise.all([1, 2].map(() => Promise.resolve().then(() => executionAsyncId())))).toEqual([0, 0])
})

test('a call served with `serve({ request, context })` runs nothing in AsyncLocalStorage: its promises get no async id', async () => {
  const run = vi.spyOn(AsyncLocalStorage.prototype, 'run')
  const enterWith = vi.spyOn(AsyncLocalStorage.prototype, 'enterWith')
  try {
    const telefunc = new Telefunc({ telefunctions: { whoami: async () => getContext<{ user: string }>().user } })
    const app = new Hono()
    app.all(
      '/_telefunc',
      async (c) => (await telefunc.serve({ request: c.req.raw, context: { user: 'alice' } })) ?? c.notFound(),
    )
    const server = honoServe({ fetch: app.fetch, port: 0, hostname: '127.0.0.1' })
    await once(server, 'listening')
    const address = server.address()
    if (address === null || typeof address === 'string') throw new Error('no port')
    const response = await fetch(`http://127.0.0.1:${address.port}/_telefunc`, {
      method: 'POST',
      headers: { 'content-type': 'text/plain', 'x-telefunc-request': 'txt' },
      body: JSON.stringify({ file: '', name: 'whoami', args: [] }),
    })
    expect(await response.text()).toContain('"alice"')
    server.close()
    await once(server, 'close')
    expect([run.mock.calls.length, enterWith.mock.calls.length]).toEqual([0, 0])
  } finally {
    run.mockRestore()
    enterWith.mockRestore()
  }
  expect(await Promise.all([1, 2].map(() => Promise.resolve().then(() => executionAsyncId())))).toEqual([0, 0])
})

test.skipIf(!hasProp(new Server(), 'shouldUpgradeCallback', 'function'))(
  'the Node adapter respects the app’s upgrade decision and keeps its listener off other routes',
  () => {
    const normal = createServer()
    const options: ServerOptions & { shouldUpgradeCallback: () => boolean } = { shouldUpgradeCallback: () => false }
    const refuses = createServer(options)
    const telefunc = new Telefunc()
    const request = new IncomingMessage(new Socket())
    for (const server of [normal, refuses]) {
      telefunc.installWebSocket(server)
      if (!hasProp(server, 'shouldUpgradeCallback', 'function')) throw new Error('Upgrade callback missing')
      request.url = '/_telefunc?_telefunc=ws'
      expect(server.shouldUpgradeCallback(request)).toBe(server === normal)
      request.url = '/other'
      expect(server.shouldUpgradeCallback(request)).toBe(false)
    }
  },
)
