import { expect, it, vi } from 'vitest'
import { once } from 'node:events'
import { createServer, request } from 'node:http'
import type { AddressInfo } from 'node:net'
import { setTelefuncLoaders } from './runTelefunc/viteCatalog/loadBuildEntry.js'
import { isBuildEntryReady } from './runTelefunc/buildEntry.js'
import { Telefunc } from '../../serve/node.js'
import { projectInfo } from '../../utils/projectInfo.js'

// A build of this Telefunc version, configured with `config.channel.transports = ['sse']`
vi.mock('@brillout/vite-plugin-server-entry/runtime', () => ({
  importServerProductionEntry: async () =>
    setTelefuncLoaders({
      loadTelefuncFiles: async () => ({ telefuncFilesGlob: {} }),
      loadManifest: () => ({ version: projectInfo.projectVersion, config: { channel: { transports: ['sse'] } } }),
    }),
}))

it("refuses a WebSocket upgrade when the build's transports exclude WebSocket", async () => {
  const telefunc = new Telefunc()
  const server = createServer(async (req, res) => {
    if (!(await telefunc.serve({ req, res }))) res.writeHead(404).end()
  })
  telefunc.installWebSocket(server)
  server.listen(0, '127.0.0.1')
  await once(server, 'listening')
  const { port } = server.address() as AddressInfo
  expect(await isBuildEntryReady()).toBe(true)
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
  const [response] = await once(upgrade, 'response')
  response.resume()
  expect(response.statusCode).toBe(400)
  server.close()
})
