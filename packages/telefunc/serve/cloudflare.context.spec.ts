import { assert, expect, test, vi } from 'vitest'

vi.mock('cloudflare:workers', () => ({
  DurableObject: class {
    constructor(
      readonly ctx: unknown,
      readonly env: unknown,
    ) {}
  },
}))
vi.mock('crossws/adapters/cloudflare', () => ({ default: () => ({ handleDurableInit() {} }) }))

import { Telefunc } from './cloudflare.js'
import { config } from '../node/server/serverConfig.js'
import { getContext } from '../node/server/context/getContext.js'
import { registerTelefunction } from '../node/server/runTelefunc/loadTelefuncFilesUsingRegistration.js'

config.disableNamingConvention = true
registerTelefunction(async () => getContext<{ name: string }>().name, 'whoami', '/cloudflare.context.telefunc.ts')

test("a Durable Object's `context` callback reads the telefunction call's body from `request.clone()`", async () => {
  const context = vi.fn(async (request: Request) => ({
    name: ((await request.clone().json()) as { name: string }).name,
  }))
  const { TelefuncDurableObject } = new Telefunc({ context })
  const env = { TelefuncDurableObject: { get() {}, idFromName() {} } }
  const instance = new TelefuncDurableObject({ id: { name: 'telefunc-shard-weur-1' } } as DurableObjectState, env)
  const request = new Request('https://telefunc.test/_telefunc', {
    method: 'POST',
    headers: { 'x-telefunc-request': 'txt' },
    body: JSON.stringify({ file: '/cloudflare.context.telefunc.ts', name: 'whoami', args: [] }),
  })
  assert(instance.fetch)
  const response = await instance.fetch(request)
  expect([response.status, await response.json()]).toEqual([200, { ret: 'whoami' }])
  expect(context).toHaveBeenCalledWith(request, env)
})
