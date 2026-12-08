import { describe, expect, it, onTestFinished, vi } from 'vitest'
import { createServer } from 'node:http'
import type { AddressInfo } from 'node:net'
import { stringify } from '@brillout/json-serializer/stringify'
import { serve } from './telefunc.js'
import { shield } from './shield.js'
import { registerTelefunction } from './runTelefunc/loadTelefuncFilesUsingRegistration.js'
import type { Telefunctions } from './runTelefunc/telefunctions.js'
import { Telefunc } from '../../serve/node.js'
import { getContext, provideTelefuncContext } from './context/getContext.js'
import { Channel } from '../../wire-protocol/channel/server/ServerChannel.js'
import { createClient } from '../../client/createClient.js'
import { withContext } from '../../client/withContext.js'
import { close } from '../../client/close.js'
import { abort } from '../../client/abort.js'
import { REQUEST_KIND_REFUSAL, refusalContentType } from '../../wire-protocol/refusal.js'

// After an e2e build, `node_modules` points to that app's server entry, whose `.telefunc.js` files would replace these.
vi.mock('@brillout/vite-plugin-server-entry/runtime', () => ({ importServerProductionEntry: async () => false }))

const call = (body: unknown, telefunctions?: Telefunctions) =>
  serve({
    url: '/_telefunc',
    method: 'POST',
    headers: { 'content-type': 'text/plain', 'x-telefunc-request': 'txt' },
    body: stringify(body),
    telefunctions,
  })

describe('serve({ telefunctions })', () => {
  const telefunctions = {
    getTime: async () => 12345,
    repeat: shield([shield.type.string, shield.type.number], async (text: string, times: number) => text.repeat(times)),
  }

  it('validates arguments with shield(), given its type arguments in either order, and refuses them without', async () => {
    expect(await (await call({ name: 'repeat', args: ['ab', 2] }, telefunctions)).getBody()).toContain('abab')
    const consoleError = vi.spyOn(console, 'error').mockImplementation(() => {})
    onTestFinished(() => consoleError.mockRestore())
    expect((await call({ name: 'repeat', args: [2, 3] }, telefunctions)).statusCode).toBe(422)
    expect((await call({ name: 'getTime', args: ['x'] }, telefunctions)).statusCode).toBe(422)
    const order = async (sku: string, quantity: number) => `${quantity} ${sku}`
    type Args = [sku: string, quantity: number]
    const typed = {
      shieldFirst: shield<Args, Args, typeof order>([shield.type.string, shield.type.number], order),
      shieldLast: shield<Args, Args, typeof order>(order, [shield.type.string, shield.type.number]),
    }
    for (const name of ['shieldFirst', 'shieldLast']) {
      expect(await (await call({ name, args: ['A', 3] }, typed)).getBody()).toContain('3 A')
    }
  })

  it('answers 400 to what it was not passed', async () => {
    const consoleError = vi.spyOn(console, 'error').mockImplementation(() => {})
    onTestFinished(() => consoleError.mockRestore())
    for (const body of [
      { name: 'constructor', args: [] },
      { name: 'toString', args: [] },
      { name: 'missing', args: [] },
      { file: 'getTime', name: 'getTime', args: [] },
      { file: '/pages/todo.telefunc.ts', name: 'getTime', args: [] },
    ]) {
      expect((await call(body, telefunctions)).statusCode).toBe(400)
    }
    expect((await call({ name: 'getTime', args: [] })).statusCode).toBe(400)
  })

  it('serves to each instance its own telefunctions at the URL it is mounted on, and a registered file by its path', async () => {
    registerTelefunction(async () => 'registered', 'hello', '/hello.telefunc.ts')
    const a = new Telefunc({ telefunctions: { hello: async () => 'a' } })
    const b = new Telefunc({ telefunctions: { hello: async () => 'b' } })
    const request = (url: string, file?: string) =>
      new Request(url, {
        method: 'POST',
        headers: { 'content-type': 'text/plain', 'x-telefunc-request': 'txt' },
        body: JSON.stringify({ file, name: 'hello', args: [] }),
      })
    expect(await (await a.serve({ request: request('http://localhost/api/public') }))!.text()).toContain('"a"')
    expect(await (await b.serve({ request: request('http://localhost/api/admin') }))!.text()).toContain('"b"')
    const registered = request('http://localhost/api/public', '/hello.telefunc.ts')
    expect(await (await a.serve({ request: registered }))!.text()).toContain('"registered"')
  })

  it("leaves a request without Telefunc's header or URL parameter to the app, and refuses one with only the parameter", async () => {
    const telefunc = new Telefunc({ telefunctions })
    const body = JSON.stringify({ name: 'getTime', args: [] })
    const post = (url: string) => telefunc.serve({ request: new Request(url, { method: 'POST', body }) })
    expect(await post('http://localhost/_telefunc')).toBe(undefined)
    expect(await post('http://localhost/_telefunc?_telefunc=ws')).toBe(undefined)
    const consoleError = vi.spyOn(console, 'error').mockImplementation(() => {})
    const refused = await post('http://localhost/api?_telefunc=txt')
    consoleError.mockRestore()
    expect(refused!.status).toBe(400)
    expect(refused!.headers.get('content-type')).toBe(refusalContentType(REQUEST_KIND_REFUSAL))
  })
})

describe('createClient()', () => {
  const telefunctions = {
    greet: shield([shield.type.string], async (name: string) => `Hello ${name}`),
    async *count() {
      yield 1
      yield 2
    },
  }
  const server = new Telefunc({ telefunctions })
  // A custom fetch that hands each request to `server`, and records what it was given.
  const fetchFrom = (inputs: string[], requests: Request[]) => async (input: RequestInfo | URL, init?: RequestInit) => {
    inputs.push(String(input))
    const request = new Request(new URL(String(input), 'http://localhost'), init)
    requests.push(request)
    return (await server.serve({ request }))!
  }

  it('calls a server over HTTP at a full URL', async () => {
    const http = createServer(async (req, res) => {
      if (!(await server.serve({ req, res }))) res.writeHead(404).end()
    })
    await new Promise<void>((resolve) => http.listen(0, '127.0.0.1', resolve))
    onTestFinished(() => void http.close())
    const { port } = http.address() as AddressInfo
    const client = createClient<typeof telefunctions>({ url: `http://127.0.0.1:${port}/_telefunc` })
    expect((client as { then?: unknown }).then).toBe(undefined)
    expect(await client.greet('Alice')).toBe('Hello Alice')
    for (const counting of [client.count(), await client.count()]) {
      const counted: number[] = []
      for await (const n of counting) counted.push(n)
      expect(counted).toEqual([1, 2])
    }
  })

  it('passes a relative URL to a custom fetch as is, and needs one off the page', async () => {
    const inputs: string[] = []
    const client = createClient<typeof telefunctions>({ fetch: fetchFrom(inputs, []) })
    expect(await client.greet('Bob')).toBe('Hello Bob')
    expect(inputs[0]).toMatch(/^\/_telefunc\?/)
    await expect(async () => createClient<typeof telefunctions>().greet('Bob')).rejects.toThrow(
      'There is no HTTP origin for the relative Telefunc URL "/_telefunc"',
    )
  })

  it('sends each client its own headers, which a call overrides in any case', async () => {
    const requests: Request[] = []
    const fetch = fetchFrom([], requests)
    const alice = createClient<typeof telefunctions>({ headers: { Authorization: 'alice' }, fetch })
    const anonymous = createClient<typeof telefunctions>({ fetch })
    await alice.greet('a')
    await anonymous.greet('b')
    await withContext(alice.greet, { headers: { AUTHORIZATION: 'admin' } })('c')
    expect(requests.map((request) => request.headers.get('authorization'))).toEqual(['alice', null, 'admin'])
  })

  it("keys a telefunction by its client's URL and header names, in any case, never by their values", () => {
    const key = (client: object) => (client as { greet: { _key: string } }).greet._key
    const a = createClient({ headers: { Authorization: 'alice' } })
    const b = createClient({ headers: { authorization: 'bob' } })
    expect(key(a)).toBe('telefunc:/_telefunc:authorization:greet')
    expect(key(b)).toBe(key(a))
    expect(key(createClient())).toBe('telefunc:/_telefunc::greet')
    expect(key(createClient({ url: '/api' }))).toBe('telefunc:/api::greet')
  })
})

describe('new Telefunc({ telefunctions, client })', () => {
  it("runs the client's calls in this process, in the caller's context, and returns their values", async () => {
    const fetch = vi.spyOn(globalThis, 'fetch')
    onTestFinished(() => fetch.mockRestore())
    const bytes = new ReadableStream()
    let ended = false
    const telefunctions = {
      user: async () => getContext<{ user: string }>().user,
      bytes: async () => bytes,
      async *ticks() {
        try {
          for (let i = 0; ; i++) yield `${getContext<{ user: string }>().user}:${i}`
        } finally {
          ended = true
        }
      },
    }
    const client = createClient<typeof telefunctions>()
    const other = createClient<{ user: () => Promise<string> }>()
    new Telefunc({ telefunctions, client })
    new Telefunc({ telefunctions: { user: async () => 'other' }, client: other })
    expect(await provideTelefuncContext({ user: 'alice' }, () => client.user())).toBe('alice')
    expect(await other.user()).toBe('other')
    expect(await client.bytes()).toBeInstanceOf(ReadableStream)
    const ticks: string[] = []
    for await (const tick of provideTelefuncContext({ user: 'bob' }, () => client.ticks())) {
      ticks.push(tick)
      if (ticks.length === 2) break
    }
    expect(ticks).toEqual(['bob:0', 'bob:1'])
    expect(ended).toBe(true)
    expect(fetch).not.toHaveBeenCalled()
  })

  it('aborts a call by its signal, and refuses a channel and HTTP headers', async () => {
    const telefunctions = {
      slow: () => new Promise<string>(() => {}),
      chat: async () => new Channel().client,
    }
    const client = createClient<typeof telefunctions>()
    new Telefunc({ telefunctions, client })
    const controller = new AbortController()
    const slow = withContext(client.slow, { signal: controller.signal })()
    controller.abort()
    await expect(slow).rejects.toMatchObject({ isAbort: true })
    await expect(client.chat()).rejects.toThrow('returned a channel')
    expect(() => withContext(client.slow, { headers: { authorization: 'x' } })()).toThrow('Cannot send HTTP `headers`')
  })

  it("ends a returned stream, a nested one too, on close(), abort() and the call's signal", async () => {
    const cancelled: string[] = []
    const numbers = (name: string) =>
      new ReadableStream<number>({
        pull: (controller) => controller.enqueue(1),
        cancel: () => void cancelled.push(name),
      })
    const telefunctions = {
      numbers: async (name: string) => numbers(name),
      nested: async () => ({ numbers: numbers('nested') }),
    }
    const client = createClient<typeof telefunctions>()
    new Telefunc({ telefunctions, client })
    const closed = await client.numbers('closed')
    const closedReader = closed.getReader()
    await closedReader.read()
    await close(closed)
    expect(await closedReader.read()).toEqual({ done: true, value: undefined })
    const aborted = await client.numbers('aborted')
    abort(aborted)
    await expect(aborted.getReader().read()).rejects.toThrow('Aborted telefunction call numbers()')
    const controller = new AbortController()
    const signalled = await withContext(client.numbers, { signal: controller.signal })('signalled')
    controller.abort()
    await expect(signalled.getReader().read()).rejects.toThrow('Aborted telefunction call numbers()')
    const nested = await client.nested()
    await close(nested)
    expect(await nested.numbers.getReader().read()).toEqual({ done: true, value: undefined })
    expect(cancelled).toEqual(['closed', 'aborted', 'signalled', 'nested'])
  })

  it("reads a returned generator, a nested one too, in the caller's context till close() or the call's abort", async () => {
    const telefunctions = {
      nested: async () => ({
        ticks: (async function* () {
          for (let i = 0; ; i++) yield `${getContext<{ user: string }>().user}:${i}`
        })(),
      }),
      async *waits() {
        yield 'first'
        await new Promise(() => {})
      },
    }
    const client = createClient<typeof telefunctions>()
    new Telefunc({ telefunctions, client })
    const nested = await provideTelefuncContext({ user: 'carol' }, () => client.nested())
    expect(await nested.ticks.next()).toEqual({ value: 'carol:0', done: false })
    await close(nested)
    expect(await nested.ticks.next()).toEqual({ value: undefined, done: true })
    const closed = await client.waits()
    await closed.next()
    const pending = closed.next()
    await close(closed)
    expect(await pending).toEqual({ value: undefined, done: true })
    const controller = new AbortController()
    const aborted = await withContext(client.waits, { signal: controller.signal })()
    await aborted.next()
    controller.abort()
    await expect(aborted.next()).rejects.toThrow('Aborted telefunction call waits()')
  })

  it('binds only a client whose URL is a pathname', () => {
    const telefunctions = { user: async () => 'local' }
    const client = createClient<typeof telefunctions>({ url: 'https://api.example.com/_telefunc' })
    expect(() => new Telefunc({ telefunctions, client })).toThrow('its `url` should be a pathname')
  })
})
