import { expect, it, onTestFinished, vi } from 'vitest'
import { once } from 'node:events'
import { createServer, request, type Server } from 'node:http'
import type { AddressInfo } from 'node:net'
import { serve } from './telefunc.js'
import { registerTelefunction } from './runTelefunc/loadTelefuncFilesUsingRegistration.js'
import { setTelefuncLoaders } from './runTelefunc/loadTelefuncFilesUsingVite/loadBuildEntry.js'
import { Telefunc } from '../../serve/node.js'

// The build the server finds: none it may read (Deno without `--allow-read`), another framework's entry, or a stale Telefunc build.
type Build = 'unreadable' | 'foreign' | 'stale'
const entry = vi.hoisted(() => ({ build: 'unreadable' as Build, importMs: 0 }))
vi.mock('@brillout/vite-plugin-server-entry/runtime', () => ({
  importServerProductionEntry: async () => {
    await new Promise((resolve) => setTimeout(resolve, entry.importMs))
    if (entry.build === 'unreadable') throw Object.assign(new Error('Requires read access'), { name: 'NotCapable' })
    if (entry.build === 'foreign') return true
    const manifest = { version: '0.0.0', config: {} }
    setTelefuncLoaders({ loadTelefuncFiles: async () => ({ telefuncFilesGlob: {} }), loadManifest: () => manifest })
    return true
  },
}))

// As on Node, where Vite doesn't bundle Telefunc
vi.stubEnv('SSR', false)

it('takes WebSocket upgrades and calls of explicit telefunctions when it may not read the build or another framework owns it', async () => {
  const consoleError = vi.spyOn(console, 'error').mockImplementation(() => {})
  onTestFinished(() => consoleError.mockRestore())
  for (const build of ['unreadable', 'foreign'] as const) {
    useBuild(build)
    expect(await upgradeStatus()).toBe(101)
    expect((await call(undefined, { hello: async () => 'passed' })).statusCode).toBe(200)
  }
  expect(consoleError).not.toHaveBeenCalled()
})

it('fails every call and refuses a WebSocket upgrade when the build fails to load', async () => {
  const consoleError = vi.spyOn(console, 'error').mockImplementation(() => {})
  onTestFinished(() => consoleError.mockRestore())
  useBuild('stale')
  registerTelefunction(async () => 'registered', 'hello', '/hello.telefunc.ts')
  expect((await call('/hello.telefunc.ts')).statusCode).toBe(500)
  expect(String(consoleError.mock.calls[0]![0])).toContain('Re-build your app')
  expect((await call(undefined, { hello: async () => 'passed' })).statusCode).toBe(500)
  expect(await upgradeStatus()).toBe(500)
})

it('keeps running when a client resets its WebSocket upgrade while the build loads', async () => {
  const uncaught: unknown[] = []
  const onUncaught = (err: unknown) => void uncaught.push(err)
  process.on('uncaughtException', onUncaught)
  onTestFinished(() => void process.off('uncaughtException', onUncaught))
  useBuild('unreadable', { importMs: 100 })
  const server = await listen()
  const upgrade = requestUpgrade(server).on('error', () => {})
  await once(server, 'upgrade')
  upgrade.socket!.resetAndDestroy()
  expect(await upgradeStatus()).toBe(101)
  expect(uncaught).toEqual([])
})

function useBuild(build: Build, { importMs = 0 } = {}): void {
  entry.build = build
  entry.importMs = importMs
  delete (globalThis as any)._telefunc['loadTelefuncFilesUsingVite.ts']?.productionEntry
}

function call(file: string | undefined, telefunctions?: Record<string, () => Promise<unknown>>) {
  return serve({
    url: '/_telefunc',
    method: 'POST',
    headers: { 'content-type': 'text/plain', 'x-telefunc-request': 'txt' },
    body: JSON.stringify({ file, name: 'hello', args: [] }),
    telefunctions,
  })
}

async function upgradeStatus(): Promise<number> {
  const upgrade = requestUpgrade(await listen())
  return new Promise((resolve, reject) => {
    upgrade.once('response', (response) => resolve(response.resume().statusCode!))
    upgrade.once('upgrade', (response, socket) => {
      socket.destroy()
      resolve(response.statusCode!)
    })
    upgrade.once('error', reject)
  })
}

async function listen(): Promise<Server> {
  const telefunc = new Telefunc({ telefunctions: { hello: async () => 'passed' } })
  const server = createServer(async (req, res) => {
    if (!(await telefunc.serve({ req, res }))) res.writeHead(404).end()
  })
  telefunc.installWebSocket(server)
  server.listen(0, '127.0.0.1')
  await once(server, 'listening')
  onTestFinished(() => void server.close())
  return server
}

function requestUpgrade(server: Server) {
  return request({
    host: '127.0.0.1',
    port: (server.address() as AddressInfo).port,
    path: '/_telefunc?_telefunc=ws',
    headers: {
      connection: 'Upgrade',
      upgrade: 'websocket',
      'sec-websocket-key': 'dGhlIHNhbXBsZSBub25jZQ==',
      'sec-websocket-version': '13',
    },
  }).end()
}
