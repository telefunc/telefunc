import { expect, test, vi } from 'vitest'
import { Telefunc } from './node.js'
import { config } from '../node/server/serverConfig.js'
import { getContext } from '../node/server/context/getContext.js'
import { registerTelefunction } from '../node/server/runTelefunc/loadTelefuncFilesUsingRegistration.js'

config.disableNamingConvention = true
registerTelefunction(async () => getContext<{ user?: string }>().user, 'whoami', '/whoami.telefunc.ts')

function call({ path = '/_telefunc', kind = 'txt', method = 'POST' } = {}): Request {
  const body = method === 'POST' ? JSON.stringify({ file: '/whoami.telefunc.ts', name: 'whoami', args: [] }) : null
  return new Request(`http://localhost${path}`, { method, headers: { 'x-telefunc-request': kind }, body })
}

test('`serve({ context })` calls a `context` function only for a telefunction call', async () => {
  const telefunc = new Telefunc()
  const context = vi.fn(async () => ({ user: 'alice' }))
  const response = await telefunc.serve({ request: call(), context })
  expect(JSON.parse(await response!.text()).ret).toBe('alice')
  expect(await telefunc.serve({ request: call({ path: '/other' }), context })).toBeUndefined()
  for (const request of [call({ kind: 'sse' }), call({ method: 'GET' }), call({ kind: '' })]) {
    expect((await telefunc.serve({ request, context }))?.status).not.toBe(200)
  }
  expect(context).toHaveBeenCalledTimes(1)
})

test('`serve({ context })` rejects when a `context` function throws or returns no object', async () => {
  const telefunc = new Telefunc()
  const error = new Error('no session')
  const throwing = async () => {
    throw error
  }
  await expect(telefunc.serve({ request: call(), context: throwing })).rejects.toBe(error)
  const notAnObject = async () => 'alice' as any
  await expect(telefunc.serve({ request: call(), context: notAnObject })).rejects.toThrow(/should return an object/)
})
