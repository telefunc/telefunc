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
