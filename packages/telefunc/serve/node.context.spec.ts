import { expect, onTestFinished, test, vi } from 'vitest'
import { once } from 'node:events'
import { createServer } from 'node:http'
import { Telefunc } from './node.js'
import { config } from '../node/server/serverConfig.js'
import { getContext } from '../node/server/context/getContext.js'
import { registerTelefunction } from '../node/server/runTelefunc/loadTelefuncFilesUsingRegistration.js'
import { onBug } from '../node/server/runTelefunc/onBug.js'

config.disableNamingConvention = true
const whoami = vi.fn(async () => getContext<{ user?: string }>().user ?? null)
registerTelefunction(whoami, 'whoami', '/node.context.telefunc.ts')

const WHOAMI = JSON.stringify({ file: '/node.context.telefunc.ts', name: 'whoami', args: [] })

type Call = { path?: string; kind?: string; body?: string }

function call({ path = '/_telefunc', kind = 'txt', body = WHOAMI }: Call = {}): Request {
  return new Request(`http://telefunc.test${path}`, { method: 'POST', headers: { 'x-telefunc-request': kind }, body })
}

async function readUser(response: Response | undefined) {
  expect(response?.status).toBe(200)
  return JSON.parse(await response!.text()).ret
}

test('`serve({ request })` runs the telefunction with the context, or the context a function returns', async () => {
  const telefunc = new Telefunc()
  expect(await readUser(await telefunc.serve({ request: call(), context: { user: 'alice' } }))).toBe('alice')
  for (const context of [vi.fn(() => ({ user: 'bob' })), vi.fn(async () => ({ user: 'bob' }))]) {
    expect(await readUser(await telefunc.serve({ request: call(), context }))).toBe('bob')
    expect(context).toHaveBeenCalledTimes(1)
  }
  // A context object is used as it is, never awaited.
  const thenable = { user: 'alice', then: (resolve: (value: unknown) => void) => resolve({ user: 'mallory' }) }
  expect(await readUser(await telefunc.serve({ request: call(), context: thenable }))).toBe('alice')
})

test('`serve({ request })` calls a `context` function only for valid telefunction calls', async () => {
  const telefunc = new Telefunc()
  const context = vi.fn(() => ({ user: 'alice' }))
  expect(await telefunc.serve({ request: call({ path: '/other' }), context })).toBeUndefined()
  const refused = [
    call({ kind: 'sse', body: '' }),
    call({ body: '{}' }),
    call({ path: '/_telefunc?_telefunc=bin' }),
    call({ body: JSON.stringify({ file: '/node.context.telefunc.ts', name: 'missing', args: [] }) }),
  ]
  for (const request of refused) expect((await telefunc.serve({ request, context }))?.status).not.toBe(200)
  expect(context).not.toHaveBeenCalled()
})

test('`serve({ request })` rejects with the error a `context` function throws', async () => {
  const telefunc = new Telefunc()
  const error = new Error('no session')
  const context = async () => {
    throw error
  }
  await expect(telefunc.serve({ request: call(), context })).rejects.toBe(error)
})

test('`serve({ request })` rejects when a `context` function returns something other than an object', async () => {
  const telefunc = new Telefunc()
  const bug = vi.fn()
  onBug(bug)
  const calls = whoami.mock.calls.length
  for (const value of ['alice', false, 42, () => ({ user: 'alice' })]) {
    const context = async () => value as any
    await expect(telefunc.serve({ request: call(), context })).rejects.toThrow(/Wrong Usage.*should return an object/)
  }
  expect(whoami).toHaveBeenCalledTimes(calls)
  expect(bug).not.toHaveBeenCalled()
  // Like no `context`: an empty one.
  for (const value of [undefined, null]) {
    expect(await readUser(await telefunc.serve({ request: call(), context: async () => value as any }))).toBe(null)
  }
})

test('`serve({ req, res })` runs the telefunction with the context a function returns', async () => {
  const telefunc = new Telefunc()
  const context = vi.fn(async () => ({ user: 'alice' }))
  let served: boolean | undefined
  const errors: unknown[] = []
  const server = createServer(async (req, res) => {
    try {
      // As a middleware may leave it: Node's own parser gives a string.
      if (req.headers['x-test-array']) req.headers['x-telefunc-request'] = [req.headers['x-telefunc-request'] as string]
      if (req.headers['x-test-sent']) res.writeHead(204).end()
      const lateContext = async () => {
        res.writeHead(503).end('deadline')
        return { user: 'alice' }
      }
      served = await telefunc.serve({ req, res, context: req.headers['x-test-late'] ? lateContext : context })
      if (!served) res.end('the app')
    } catch (err) {
      errors.push(err)
      if (!res.headersSent) res.writeHead(599).end(String(err))
    }
  })
  onTestFinished(async () => {
    server.close()
    server.closeAllConnections()
    await once(server, 'close')
  })
  server.listen(0, '127.0.0.1')
  await once(server, 'listening')
  const address = server.address()
  if (address === null || typeof address === 'string') throw new Error('no port')
  const send = (init: Call & { headers?: Record<string, string> } = {}) => {
    const request = call(init)
    for (const [name, value] of Object.entries(init.headers ?? {})) request.headers.set(name, value)
    return fetch(`http://127.0.0.1:${address.port}${new URL(request.url).pathname}${new URL(request.url).search}`, {
      method: 'POST',
      headers: request.headers,
      body: init.body ?? WHOAMI,
    })
  }

  expect(await (await send({ path: '/' })).text()).toBe('the app')
  expect((await send({ body: '{}' })).status).toBe(400)
  expect((await send({ kind: 'sse', body: '' })).status).not.toBe(200)
  expect(context).not.toHaveBeenCalled()
  expect(await readUser(await send())).toBe('alice')
  expect(await readUser(await send({ headers: { 'x-test-array': '1' } }))).toBe('alice')
  expect(context).toHaveBeenCalledTimes(2)
  // Another handler answered while the context was computed: the telefunction doesn't run.
  const calls = whoami.mock.calls.length
  const late = await send({ headers: { 'x-test-late': '1' } })
  expect([late.status, await late.text()]).toEqual([503, 'deadline'])
  expect(served).toBe(true)
  expect(whoami).toHaveBeenCalledTimes(calls)
  // Another handler answered before `serve()`.
  expect((await send({ headers: { 'x-test-sent': '1' } })).status).toBe(204)
  expect(served).toBe(true)
  expect(context).toHaveBeenCalledTimes(2)
  expect(errors).toEqual([])
})
