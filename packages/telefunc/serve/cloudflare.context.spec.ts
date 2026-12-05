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
const whoami = vi.fn(async () => getContext<{ name: string }>().name)
registerTelefunction(whoami, 'whoami', '/cloudflare.context.telefunc.ts')

function createDurableObject(context: (request: Request, env: Cloudflare.Env) => unknown) {
  // A JavaScript app can return anything: the type is bypassed on purpose.
  const { TelefuncDurableObject } = new Telefunc({ context: context as () => object })
  const env = { TelefuncDurableObject: { get() {}, idFromName() {} } }
  const instance = new TelefuncDurableObject({ id: { name: 'telefunc-shard-weur-1' } } as DurableObjectState, env)
  assert(instance.fetch)
  return { fetch: instance.fetch.bind(instance), env }
}

function callWhoami() {
  return new Request('https://telefunc.test/_telefunc', {
    method: 'POST',
    headers: { 'x-telefunc-request': 'txt' },
    body: JSON.stringify({ file: '/cloudflare.context.telefunc.ts', name: 'whoami', args: [] }),
  })
}

test("a Durable Object's `context` callback reads the telefunction call's body from `request.clone()`", async () => {
  const context = vi.fn(async (request: Request) => ({
    name: ((await request.clone().json()) as { name: string }).name,
  }))
  const { fetch, env } = createDurableObject(context)
  const request = callWhoami()
  const response = await fetch(request)
  expect([response.status, await response.json()]).toEqual([200, { ret: 'whoami' }])
  expect(context).toHaveBeenCalledWith(request, env)
})

test("a Durable Object rejects a function returned by its `context` callback and doesn't call it", async () => {
  const returnedFunction = vi.fn(() => ({ name: 'unexpected' }))
  const { fetch } = createDurableObject(async () => returnedFunction)
  whoami.mockClear()
  await expect(fetch(callWhoami())).rejects.toThrow('should be an object')
  expect(returnedFunction).not.toHaveBeenCalled()
  expect(whoami).not.toHaveBeenCalled()
})
