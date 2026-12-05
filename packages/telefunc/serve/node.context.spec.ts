import { expect, test, vi } from 'vitest'
import { once } from 'node:events'
import { createServer } from 'node:http'
import { Telefunc } from './node.js'

const URL_BASE = 'http://telefunc.test'

function call(path: string, init: RequestInit & { kind?: string } = {}): Request {
  const headers = new Headers(init.headers)
  if (init.kind) headers.set('x-telefunc-request', init.kind)
  return new Request(`${URL_BASE}${path}`, { ...init, headers })
}

test('`serve({ request })` computes a `context` function only for telefunction calls', async () => {
  const telefunc = new Telefunc()
  const context = vi.fn(() => ({ user: 'alice' }))
  const notCalls = [
    call('/'),
    call('/other', { method: 'POST', body: '{}', kind: 'txt' }),
    call('/_telefunc', { headers: { upgrade: 'websocket', connection: 'upgrade' } }),
    call('/_telefunc', { method: 'POST', body: '{}', kind: 'sse' }),
    call('/_telefunc', { method: 'POST', body: '{}' }),
    call('/_telefunc', { kind: 'txt' }),
  ]
  for (const request of notCalls) await telefunc.serve({ request, context })
  expect(context).not.toHaveBeenCalled()

  await telefunc.serve({ request: call('/_telefunc', { method: 'POST', body: '{}', kind: 'txt' }), context })
  expect(context).toHaveBeenCalledTimes(1)
  const asyncContext = vi.fn(async () => ({ user: 'alice' }))
  await telefunc.serve({
    request: call('/_telefunc', { method: 'POST', body: '{}', kind: 'bin' }),
    context: asyncContext,
  })
  expect(asyncContext).toHaveBeenCalledTimes(1)
})

test('`serve({ request })` rejects with the error a `context` function throws', async () => {
  const telefunc = new Telefunc()
  const request = call('/_telefunc', { method: 'POST', body: '{}', kind: 'txt' })
  const context = async () => {
    throw new Error('no session')
  }
  await expect(telefunc.serve({ request, context })).rejects.toThrow('no session')
})

test('`serve({ req, res })` computes a `context` function only for telefunction calls', async () => {
  const telefunc = new Telefunc()
  const context = vi.fn(async () => ({ user: 'alice' }))
  const server = createServer(async (req, res) => {
    if (!(await telefunc.serve({ req, res, context }))) res.end('the app')
  })
  server.listen(0, '127.0.0.1')
  await once(server, 'listening')
  const address = server.address()
  if (address === null || typeof address === 'string') throw new Error('no port')
  const send = async (path: string, init: RequestInit & { kind?: string } = {}) => {
    const request = call(path, init)
    const response = await fetch(`http://127.0.0.1:${address.port}${path}`, {
      method: request.method,
      headers: request.headers,
      body: init.body,
    })
    return response.text()
  }

  expect(await send('/')).toBe('the app')
  await send('/_telefunc', { method: 'POST', body: '{}', kind: 'sse' })
  await send('/_telefunc', { method: 'POST', body: '{}' })
  expect(context).not.toHaveBeenCalled()
  await send('/_telefunc', { method: 'POST', body: '{}', kind: 'txt' })
  expect(context).toHaveBeenCalledTimes(1)

  server.close()
  server.closeAllConnections()
  await once(server, 'close')
})
