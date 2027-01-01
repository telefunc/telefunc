import { WIRE_VERSION } from '../wire-protocol/constants.js'
import { expect, test, vi } from 'vitest'
import { Telefunc } from './node.js'
import { config } from '../node/server/serverConfig.js'
import { getContext } from '../node/server/context/getContext.js'
import { registerTelefunction } from '../node/server/runTelefunc/loadTelefuncFilesUsingRegistration.js'

// After an e2e build, `node_modules` points to that app's server entry, whose `.telefunc.js` files would shadow this test.
vi.mock('@brillout/vite-plugin-server-entry/runtime', () => ({ importServerProductionEntry: async () => false }))

config.disableNamingConvention = true
registerTelefunction(async () => getContext<{ user?: string }>().user, 'whoami', '/whoami.telefunc.ts')

function call({ path = `/_telefunc?wire=${WIRE_VERSION}`, kind = 'txt', method = 'POST' } = {}): Request {
  const body = method === 'POST' ? JSON.stringify({ file: '/whoami.telefunc.ts', name: 'whoami', args: [] }) : null
  return new Request(`http://localhost${path}`, { method, headers: { 'x-telefunc-request': kind }, body })
}

test('`serve({ context })` calls a `context` function only for a telefunction call', async () => {
  const telefunc = new Telefunc()
  const context = vi.fn(async () => ({ user: 'alice' }))
  const response = await telefunc.serve({ request: call(), context })
  expect(JSON.parse(await response!.text()).ret).toBe('alice')
  expect(await telefunc.serve({ request: new Request('http://localhost/other'), context })).toBeUndefined()
  for (const request of [call({ kind: 'sse' }), call({ method: 'GET' }), call({ kind: '' })])
    await telefunc.serve({ request, context })
  expect(context).toHaveBeenCalledTimes(1)
})

test('a version refusal leaves the request body unread', async () => {
  const telefunc = new Telefunc()
  const pull = vi.fn((controller: ReadableStreamDefaultController) => controller.close())
  const body = new ReadableStream({ pull }, { highWaterMark: 0 })
  const init = { method: 'POST', headers: { 'x-telefunc-request': 'bin' }, body, duplex: 'half' }
  const request = new Request('http://localhost/_telefunc', init)
  expect((await telefunc.serve({ request }))?.status).toBe(409)
  expect(request.bodyUsed).toBe(false)
  expect(pull).not.toHaveBeenCalled()
})
