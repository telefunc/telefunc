import { expect, it, onTestFinished, vi } from 'vitest'
import { once } from 'node:events'
import { createServer, request } from 'node:http'
import type { AddressInfo } from 'node:net'
import { serve } from './telefunc.js'
import { registerTelefunction } from './runTelefunc/registryCatalog.js'
import { setTelefuncLoaders } from './runTelefunc/viteCatalog/loadBuildEntry.js'
import { waitForBuildEntry } from './runTelefunc/buildEntry.js'
import { Telefunc } from '../../serve/node.js'
import { projectInfo } from '../../utils/projectInfo.js'

// The build the server finds: none it may read (Deno without `--allow-read`), one of another Telefunc version, or one
// of this version configured with `config.channel.transports = ['sse']` and `config.stream.transport = 'sse-inline'`.
type Build = 'unreadable' | 'stale' | 'sseOnly'
const entry = vi.hoisted(() => ({ build: 'unreadable' as Build }))
vi.mock('@brillout/vite-plugin-server-entry/runtime', () => ({
  importServerProductionEntry: async () => {
    if (entry.build === 'unreadable') throw Object.assign(new Error('Requires read access'), { name: 'NotCapable' })
    const manifest =
      entry.build === 'stale'
        ? { version: '0.0.0', config: {} }
        : {
            version: projectInfo.projectVersion,
            config: { channel: { transports: ['sse'] }, stream: { transport: 'sse-inline' } },
          }
    setTelefuncLoaders({ loadTelefuncFiles: async () => ({ telefuncFilesGlob: {} }), loadManifest: () => manifest })
  },
}))

it('takes WebSocket upgrades of explicit telefunctions when it may not read the build', async () => {
  const consoleError = vi.spyOn(console, 'error').mockImplementation(() => {})
  onTestFinished(() => consoleError.mockRestore())
  useBuild('unreadable')
  expect(await upgradeStatus()).toBe(101)
  expect(await waitForBuildEntry()).toBe(true)
  expect(consoleError).not.toHaveBeenCalled()
})

it('fails every call of a `.telefunc.js` file and refuses a WebSocket upgrade when the build fails to load, and still answers explicit telefunctions', async () => {
  const consoleError = vi.spyOn(console, 'error').mockImplementation(() => {})
  onTestFinished(() => consoleError.mockRestore())
  useBuild('stale')
  registerTelefunction(async () => 'registered', 'hello', '/hello.telefunc.ts')
  expect((await call('/hello.telefunc.ts')).statusCode).toBe(500)
  expect(String(consoleError.mock.calls[0]![0])).toContain('Re-build your app')
  expect((await call(undefined, { hello: async () => 'passed' })).statusCode).toBe(200)
  expect(await upgradeStatus()).toBe(500)
  expect(await waitForBuildEntry()).toBe(false)
  expect((await call('/hello.telefunc.ts')).statusCode).toBe(500)
})

it("applies the build's settings to the first call, and refuses a WebSocket upgrade its transports exclude", async () => {
  useBuild('sseOnly')
  const stream = await call(undefined, { hello: async () => new ReadableStream({ start: (c) => c.close() }) })
  expect(new Headers(stream.headers).get('content-type')).toBe('text/event-stream')
  await stream.getBody()
  expect(await upgradeStatus()).toBe(400)
  expect(await waitForBuildEntry()).toBe(true)
})

function useBuild(build: Build): void {
  entry.build = build
  delete (globalThis as any)._telefunc['buildEntry.ts']?.buildEntry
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
  const telefunc = new Telefunc({ telefunctions: { hello: async () => 'passed' } })
  const server = createServer(async (req, res) => {
    if (!(await telefunc.serve({ req, res }))) res.writeHead(404).end()
  })
  telefunc.installWebSocket(server)
  server.listen(0, '127.0.0.1')
  await once(server, 'listening')
  onTestFinished(() => void server.close())
  const upgrade = request({
    host: '127.0.0.1',
    port: (server.address() as AddressInfo).port,
    path: '/_telefunc?_telefunc=ws',
    headers: {
      connection: 'Upgrade',
      upgrade: 'websocket',
      'sec-websocket-key': 'dGhlIHNhbXBsZSBub25jZQ==',
      'sec-websocket-version': '13',
    },
  })
  upgrade.end()
  return new Promise((resolve, reject) => {
    upgrade.once('response', (response) => resolve(response.resume().statusCode!))
    upgrade.once('upgrade', (response, socket) => {
      socket.destroy()
      resolve(response.statusCode!)
    })
    upgrade.once('error', reject)
  })
}
