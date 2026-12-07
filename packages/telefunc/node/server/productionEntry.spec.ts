import { describe, expect, it, vi } from 'vitest'
import { once } from 'node:events'
import { createServer, request } from 'node:http'
import type { AddressInfo } from 'node:net'
import { stringify } from '@brillout/json-serializer/stringify'
import { serve } from './telefunc.js'
import { registerTelefunction } from './runTelefunc/registryCatalog.js'
import { setTelefuncLoaders } from './runTelefunc/viteCatalog/loadBuildEntry.js'
import { configReady } from './runTelefunc/viteCatalog.js'
import { Telefunc } from '../../serve/node.js'

const entry = vi.hoisted(() => ({ readDenied: true }))

// Deno without `--allow-read` denies looking for `dist/server`; then a build made with another Telefunc version
vi.mock('@brillout/vite-plugin-server-entry/runtime', () => ({
  importServerProductionEntry: async () => {
    if (entry.readDenied) throw Object.assign(new Error('Requires read access'), { name: 'NotCapable' })
    setTelefuncLoaders({
      loadTelefuncFiles: async () => ({ telefuncFilesGlob: {} }),
      loadManifest: () => ({ version: '0.0.0', config: {} }),
    })
  },
}))

const call = (file: string, telefunctions?: Record<string, () => Promise<unknown>>) =>
  serve({
    url: '/_telefunc',
    method: 'POST',
    headers: { 'content-type': 'text/plain', 'x-telefunc-request': 'txt' },
    body: stringify({ file, name: 'hello', args: [] }),
    telefunctions,
  })

describe('Deno without read access', () => {
  it('takes WebSocket upgrades of explicit telefunctions', async () => {
    const consoleError = vi.spyOn(console, 'error').mockImplementation(() => {})
    const { port, server } = await listen()
    expect(await upgradeStatus(port)).toBe(101)
    expect(await configReady()).toBe(true)
    expect(consoleError).not.toHaveBeenCalled()
    server.close()
    consoleError.mockRestore()
    // The next tests import the production entry again
    entry.readDenied = false
    delete (globalThis as any)._telefunc['viteCatalog.ts'].serverProductionEntry
  })
})

describe('a production entry that fails to load', () => {
  it('fails every call of a `.telefunc.js` file, also of one the server imported', async () => {
    registerTelefunction(async () => 'registered', 'hello', '/hello.telefunc.ts')
    const consoleError = vi.spyOn(console, 'error').mockImplementation(() => {})
    expect((await call('/hello.telefunc.ts')).statusCode).toBe(500)
    expect((await call('/hello.telefunc.ts')).statusCode).toBe(500)
    expect(String(consoleError.mock.calls[0]![0])).toContain('Re-build your app')
    expect((await call('', { hello: async () => 'passed' })).statusCode).toBe(200)
    consoleError.mockRestore()
  })

  it('refuses a WebSocket upgrade, whose transports it cannot know, and still answers explicit telefunctions', async () => {
    const consoleError = vi.spyOn(console, 'error').mockImplementation(() => {})
    const { port, server } = await listen()
    expect(await upgradeStatus(port)).toBe(500)
    expect(await configReady()).toBe(false)
    expect((await call('', { hello: async () => 'passed' })).statusCode).toBe(200)
    expect((await call('/hello.telefunc.ts')).statusCode).toBe(500)
    server.close()
    consoleError.mockRestore()
  })
})

async function listen() {
  const telefunc = new Telefunc({ telefunctions: { hello: async () => 'passed' } })
  const server = createServer(async (req, res) => {
    if (!(await telefunc.serve({ req, res }))) res.writeHead(404).end()
  })
  telefunc.installWebSocket(server)
  server.listen(0, '127.0.0.1')
  await once(server, 'listening')
  return { port: (server.address() as AddressInfo).port, server }
}

async function upgradeStatus(port: number): Promise<number> {
  const upgrade = request({
    host: '127.0.0.1',
    port,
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
