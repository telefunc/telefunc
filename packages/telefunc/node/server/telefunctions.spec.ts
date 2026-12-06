import { afterEach, describe, expect, expectTypeOf, it, onTestFinished, vi } from 'vitest'
import { once } from 'node:events'
import { createServer, request as httpRequest, type IncomingMessage, type ServerResponse } from 'node:http'
import { stringify } from '@brillout/json-serializer/stringify'
import { serve } from './telefunc.js'
import { config } from './serverConfig.js'
import { Abort } from './Abort.js'
import { shield } from './shield.js'
import { registerTelefunction } from './runTelefunc/registryCatalog.js'
import type { Telefunctions } from './runTelefunc/valueCatalog.js'
import { Telefunc } from '../../serve/node.js'
import { createClient, type ClientOptions } from '../../client/createClient.js'
import * as serverClient from '../client.js'
import { withContext } from '../../client/withContext.js'
import { remoteTelefunctionCall } from '../../client/remoteTelefunctionCall.js'
import { config as clientConfig } from '../../client/clientConfig.js'
import { REQUEST_KIND_REFUSAL, refusalContentType } from '../../wire-protocol/refusal.js'
import { getMarkedRequestUrl } from '../../wire-protocol/wire/requestKind.js'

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

  it('calls a telefunction without arguments', async () => {
    const res = await call({ file: '', name: 'getTime', args: [] }, telefunctions)
    expect(res.statusCode).toBe(200)
    expect(await res.getBody()).toContain('12345')
  })

  it('refuses arguments to a telefunction without shield()', async () => {
    expect((await call({ file: '', name: 'getTime', args: ['x'] }, telefunctions)).statusCode).toBe(422)
    expect(
      (await call({ file: '', name: 'getTime', args: [BigInt('12345678901234567890')] }, telefunctions)).statusCode,
    ).toBe(422)
  })

  it('validates arguments with shield()', async () => {
    const res = await call({ file: '', name: 'repeat', args: ['ab', 2] }, telefunctions)
    expect(res.statusCode).toBe(200)
    expect(await res.getBody()).toContain('abab')
    const consoleError = vi.spyOn(console, 'error').mockImplementation(() => {})
    onTestFinished(() => consoleError.mockRestore())
    expect((await call({ file: '', name: 'repeat', args: [2, BigInt(3)] }, telefunctions)).statusCode).toBe(422)
    expect(consoleError).toHaveBeenCalledWith(expect.stringContaining('repeat() (`telefunctions`) has the wrong type'))
  })

  it('reports a usage error for a thrown symbol', async () => {
    const consoleError = vi.spyOn(console, 'error').mockImplementation(() => {})
    onTestFinished(() => consoleError.mockRestore())
    const res = await call(
      { file: '', name: 'fail', args: [] },
      {
        fail: async () => {
          throw Symbol('failure')
        },
      },
    )
    expect(res.statusCode).toBe(500)
    expect(res.err).toMatchObject({ message: expect.stringMatching(/Wrong Usage.*Symbol\(failure\)/) })
  })

  it('returns a 500 with the original thrown null-prototype object', async () => {
    const consoleError = vi.spyOn(console, 'error').mockImplementation(() => {})
    onTestFinished(() => consoleError.mockRestore())
    const error = Object.create(null)
    const res = await call(
      { file: '', name: 'fail', args: [] },
      {
        fail: async () => {
          throw error
        },
      },
    )
    expect(res.statusCode).toBe(500)
    expect(res.err).toBe(error)
  })

  it('rejects invalid arguments without logging when shieldErrors is false', async () => {
    const previous = config.log
    const consoleError = vi.spyOn(console, 'error').mockImplementation(() => {})
    onTestFinished(() => {
      config.log = previous ?? {}
      consoleError.mockRestore()
    })
    config.log = { shieldErrors: false }
    const res = await call({ file: '', name: 'repeat', args: [2, 'ab'] }, telefunctions)
    expect(res.statusCode).toBe(422)
    expect(consoleError).not.toHaveBeenCalled()
  })

  it('validates arguments with shield() given its type arguments, in either order', async () => {
    const order = async (sku: string, quantity: number) => `${quantity} ${sku}`
    type Args = Parameters<typeof order>
    const telefunctions = {
      shieldFirst: shield<Args, Args, typeof order>([shield.type.string, shield.type.number], order),
      shieldLast: shield<Args, Args, typeof order>(order, [shield.type.string, shield.type.number]),
    }
    for (const name of ['shieldFirst', 'shieldLast']) {
      expect(await (await call({ file: '', name, args: ['A', 3] }, telefunctions)).getBody()).toContain('3 A')
      expect((await call({ file: '', name, args: [3, 'A'] }, telefunctions)).statusCode).toBe(422)
    }
  })

  it('answers 400 to what it was not passed', async () => {
    const consoleError = vi.spyOn(console, 'error').mockImplementation(() => {})
    for (const body of [
      { file: '', name: 'constructor', args: [] },
      { file: '', name: 'toString', args: [] },
      { file: '', name: 'missing', args: [] },
      { file: '', name: 'get:Time', args: [] },
      { file: 'getTime', name: 'getTime', args: [] },
      { file: '/pages/todo.telefunc.ts', name: 'getTime', args: [] },
    ]) {
      expect((await call(body, telefunctions)).statusCode).toBe(400)
    }
    expect((await call({ file: '', name: 'getTime', args: [] })).statusCode).toBe(400)
    consoleError.mockRestore()
  })

  it('refuses what is not an object of functions', async () => {
    const serveWith = (telefunctions: unknown) => call({ file: '', name: 'f', args: [] }, telefunctions as any)
    await expect(serveWith([async () => {}])).rejects.toThrow('should be a plain object')
    await expect(serveWith({ f: 'f' })).rejects.toThrow('`telefunctions.f` should be a function')
    await expect(serveWith({ 'a:b': async () => {} })).rejects.toThrow("shouldn't contain `:`")
    await expect(serveWith({ then: async () => {} })).rejects.toThrow('`then` is reserved')
    expect(() => new Telefunc({ telefunctions: { f: 'f' } as any })).toThrow('`telefunctions.f` should be a function')
    for (const telefunctions of [null, false, 0, '']) {
      expect(() => new Telefunc({ telefunctions: telefunctions as any })).toThrow('should be a plain object')
    }
  })

  it('serves a telefunction named like an `Object.prototype` property', async () => {
    const res = await call({ file: '', name: 'constructor', args: [] }, { constructor: async () => 'constructor' })
    expect(await res.getBody()).toContain('"constructor"')
  })

  it('serves to each instance its own telefunctions, at the URL it is mounted on, and never the registered ones', async () => {
    registerTelefunction(async () => 'registered', 'hello', '/hello.telefunc.ts')
    const a = new Telefunc({ telefunctions: { hello: async () => 'a' } })
    const b = new Telefunc({ telefunctions: { hello: async () => 'b' } })
    const request = (url: string, file: string) =>
      new Request(url, {
        method: 'POST',
        headers: { 'content-type': 'text/plain', 'x-telefunc-request': 'txt' },
        body: JSON.stringify({ file, name: 'hello', args: [] }),
      })
    expect(await (await a.serve({ request: request('http://localhost/api/public', '') }))!.text()).toContain('"a"')
    expect(await (await b.serve({ request: request('http://localhost/api/admin', '') }))!.text()).toContain('"b"')
    const registered = request('http://localhost/api/public', '/hello.telefunc.ts')
    expect(await (await a.serve({ request: registered }))!.text()).toContain('"registered"')
    registerTelefunction('not a function' as any, 'hello', '/value.telefunc.ts')
    const consoleError = vi.spyOn(console, 'error').mockImplementation(() => {})
    expect((await a.serve({ request: request('http://localhost/api/public', '/value.telefunc.ts') }))!.status).toBe(400)
    consoleError.mockRestore()
  })

  it("leaves a request without Telefunc's header or URL parameter to the app, and refuses one with only the parameter", async () => {
    const telefunc = new Telefunc({ telefunctions })
    const body = JSON.stringify({ file: '', name: 'getTime', args: [] })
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

describe('serve({ req, res })', () => {
  // Sends a marked call to a server with these `request` listeners, and resolves with the body it answers.
  const answer = async (path: string, listeners: ((req: IncomingMessage, res: ServerResponse) => void)[]) => {
    const server = createServer()
    for (const listener of listeners) server.on('request', listener)
    server.listen(0, '127.0.0.1')
    await once(server, 'listening')
    const { port } = server.address() as { port: number }
    const body = await new Promise<string>((resolve, reject) => {
      const headers = { 'content-type': 'text/plain', 'x-telefunc-request': 'txt' }
      const req = httpRequest({ host: '127.0.0.1', port, path, method: 'POST', headers }, (res) => {
        let text = ''
        res.setEncoding('utf8').on('data', (chunk) => (text += chunk))
        res.once('end', () => resolve(text))
      })
      req.once('error', reject)
      req.end(JSON.stringify({ file: '', name: 'ping', args: [] }))
    })
    server.close()
    await once(server, 'close')
    return body
  }

  it('leaves a request to another listener that answers it before or while the call starts', async () => {
    let calls = 0
    const telefunc = new Telefunc({ telefunctions: { ping: async () => ++calls } })
    const maintenance = (_req: IncomingMessage, res: ServerResponse) => {
      res.statusCode = 503
      res.end('Maintenance')
    }
    for (const answersFirst of [false, true]) {
      let handled: Promise<boolean> | undefined
      const app = (req: IncomingMessage, res: ServerResponse) => {
        handled = (async () => {
          const isHandled = await telefunc.serve({ req, res })
          if (!isHandled) res.writeHead(404).end('the app')
          return isHandled
        })()
      }
      const body = await answer('/_telefunc', answersFirst ? [maintenance, app] : [app, maintenance])
      expect(body).toBe('Maintenance')
      expect(await handled).toBe(true)
    }
    expect(calls).toBe(0)
  })

  it('leaves a request whose target is not a URL to the app', async () => {
    const telefunc = new Telefunc({ telefunctions: { ping: async () => 'pong' } })
    const body = await answer('//', [
      async (req, res) => {
        if (!(await telefunc.serve({ req, res }))) res.end('the app')
      },
    ])
    expect(body).toBe('the app')
  })
})

describe('createClient()', () => {
  afterEach(() => {
    vi.unstubAllGlobals()
  })

  // The page's fetch() reaches serve() directly.
  const stubPage = (telefunctions: Telefunctions, requests: Request[] = []) => {
    const fetch = async (url: URL, init: RequestInit) => {
      const request = new Request(url, init)
      requests.push(request)
      const res = await serve({ request, telefunctions })
      return new Response(res.getReadableWebStream(), { status: res.statusCode, headers: res.headers })
    }
    vi.stubGlobal('window', { scrollY: 0, location: { href: 'http://localhost/' }, fetch, addEventListener() {} })
    vi.stubGlobal('fetch', fetch)
  }

  it('calls the telefunctions passed to serve()', async () => {
    const api = {
      greet: shield([shield.type.string], async (name: string) => `Hello ${name}`),
      async *count() {
        yield 1
        yield 2
      },
    }
    stubPage(api)
    const client = createClient<typeof api>({ url: '/_telefunc' })
    expect((client as { then?: unknown }).then).toBe(undefined)
    expect(await client.greet('Alice')).toBe('Hello Alice')
    const counted: number[] = []
    for await (const n of client.count()) counted.push(n)
    expect(counted).toEqual([1, 2])
    const thenCounted = await client.count().then(async (numbers) => {
      const values: number[] = []
      for await (const n of numbers) values.push(n)
      return values
    })
    expect(thenCounted).toEqual([1, 2])
    const awaitCounted: number[] = []
    for await (const n of await client.count()) awaitCounted.push(n)
    expect(awaitCounted).toEqual([1, 2])
  })

  it('uses the same typed callers and keys on the server and in the browser', () => {
    interface InterfaceApi {
      identify(): Promise<string>
    }
    const options: serverClient.ClientOptions = { url: '/api', headers: { 'X-Units': 'metric' } }
    const client = createClient<InterfaceApi>(options)
    const server = serverClient.createClient<InterfaceApi>(options)
    expectTypeOf(client.identify).returns.toEqualTypeOf<Promise<string>>()
    expectTypeOf(server.identify).toEqualTypeOf<typeof client.identify>()
    expect(server.identify).toBe(server.identify)
    expect(server.identify.name).toBe('identify')
    expect(server.identify).toHaveProperty('_key', (client.identify as { _key?: string })._key)
  })

  it('identifies an aborted call to an explicitly registered telefunction', async () => {
    const api = {
      deny: async () => {
        throw Abort('denied')
      },
    }
    stubPage(api)
    await expect(createClient<typeof api>().deny()).rejects.toMatchObject({
      name: 'Abort',
      abortValue: 'denied',
      message: 'Aborted telefunction call deny() (`telefunctions`).',
    })
  })

  it('identifies an explicitly registered telefunction when its arguments cannot be serialized', () => {
    const api = { echo: async (value: unknown) => value }
    stubPage(api)
    const circular = { self: {} }
    circular.self = circular
    expect(() => createClient<typeof api>().echo(circular)).toThrow(
      'Cannot serialize arguments for telefunction echo() (`telefunctions`).',
    )
  })

  it("replaces the page's and a client's default header with a more specific one, whatever their case", async () => {
    const api = { meta: async () => 'meta' }
    onTestFinished(() => {
      clientConfig.headers = {}
    })
    clientConfig.headers = { 'X-Units': 'metric', 'x-keep': 'yes' }
    const requests: Request[] = []
    stubPage(api, requests)
    const client = createClient<typeof api>({
      url: '/_telefunc',
      headers: { 'X-Custom': 'default', 'x-base': 'base', 'x-units': 'imperial' },
    })
    await withContext(client.meta, { headers: { 'x-custom': 'override' } })()
    expect(requests[0]!.headers.get('x-custom')).toBe('override')
    expect(requests[0]!.headers.get('x-base')).toBe('base')
    expect(requests[0]!.headers.get('x-units')).toBe('imperial')
    expect(requests[0]!.headers.get('x-keep')).toBe('yes')
  })

  it("sends the page's headers as the app updates them on the wire a call's callback opens", async () => {
    const api = { subscribe: shield([shield.type.function], async (_onMessage: Function) => 'subscribed') }
    onTestFinished(() => {
      clientConfig.headers = {}
    })
    const isWire = (request: Request) => request.headers.get('x-telefunc-request') === 'sse'
    for (const getSubscribe of [
      () => createClient<typeof api>().subscribe,
      () => createClient<typeof api>({ headers: {} }).subscribe,
      () => withContext(createClient<typeof api>().subscribe, { headers: {} }),
      // As the transformer compiles a `.telefunc.ts` export for the client
      () => withContext((...args: unknown[]) => remoteTelefunctionCall('', 'subscribe', args), { headers: {} }),
    ]) {
      const requests: Request[] = []
      stubPage(api, requests)
      const headers = { 'x-language': 'en' }
      clientConfig.headers = headers
      const subscribed = getSubscribe()(() => {})
      headers['x-language'] = 'fr'
      expect(await subscribed).toBe('subscribed')
      await vi.waitFor(() => expect(requests.some(isWire)).toBe(true))
      expect(new Set(requests.filter(isWire).map((request) => request.headers.get('x-language')))).toEqual(
        new Set(['fr']),
      )
    }
  })

  it('reads no symbol as a telefunction, on the server as in the browser', () => {
    for (const client of [createClient(), serverClient.createClient()] as Record<symbol, unknown>[]) {
      expect(client[Symbol.iterator]).toBe(undefined)
      expect(client[Symbol.toPrimitive]).toBe(undefined)
    }
  })

  it('gives useData() a key per server, default headers and function', () => {
    type Api = { identify: () => Promise<string>; locate: () => Promise<string> }
    const keyOf = (options: ClientOptions, name: keyof Api = 'identify') =>
      (createClient<Api>(options)[name] as { _key?: string })._key
    expect(keyOf({})).toBeTypeOf('string')
    expect(keyOf({})).not.toBe(keyOf({}, 'locate'))
    expect(keyOf({ url: 'https://a.example/_telefunc' })).not.toBe(keyOf({ url: 'https://b.example/_telefunc' }))
    expect(keyOf({ headers: { 'X-Units': 'metric' } })).not.toBe(keyOf({ headers: { 'X-Units': 'imperial' } }))
    expect(keyOf({ headers: { 'X-Units': 'metric' } })).not.toBe(keyOf({}))
    expect(keyOf({ headers: { 'X-Units': 'metric' } })).toBe(keyOf({ headers: { 'x-units': 'metric' } }))
    expect(keyOf({ headers: { 'X-Units': 'metric', 'Accept-Language': 'en' } })).toBe(
      keyOf({ headers: { 'accept-language': 'en', 'x-units': 'metric' } }),
    )
    expect(keyOf({ headers: { 'Accept-Language': 'en', 'accept-language': 'fr' } })).not.toBe(
      keyOf({ headers: { 'accept-language': 'fr' } }),
    )
    const options = { headers: { 'accept-language': 'de' } }
    const { identify } = createClient<Api>(options) as { identify: { _key?: string } }
    const germanKey = identify._key
    options.headers['accept-language'] = 'en'
    expect(identify._key).not.toBe(germanKey)
    expect(createClient<Api>().identify.name).toBe('identify')
  })

  it("types a promise's own properties out of the call's result", () => {
    type Api = { version: () => Promise<string> & { child: { pid: number } } }
    expectTypeOf(createClient<Api>().version).returns.toEqualTypeOf<Promise<string>>()
  })

  it('types the call of a thenable that is also async iterable as the server awaits it', () => {
    type Query = PromiseLike<string[]> & AsyncIterable<string> & { exec: () => Promise<string[]> }
    type Api = { orders: () => Query }
    expectTypeOf(createClient<Api>().orders).returns.toEqualTypeOf<Promise<string[]>>()
  })
})

describe('getMarkedRequestUrl()', () => {
  it.each([
    { env: 'no window', window: undefined },
    { env: 'no location', window: { scrollY: 0 } },
    { env: 'about:blank', window: { location: { href: 'about:blank' } } },
  ])('marks a root-relative URL with $env', ({ window }) => {
    vi.stubGlobal('window', window)
    onTestFinished(() => {
      vi.unstubAllGlobals()
    })
    expect(getMarkedRequestUrl('/_telefunc?existing=1#fragment', 'txt')).toBe(
      '/_telefunc?existing=1&_telefunc=txt#fragment',
    )
  })

  it('requires a base for protocol-relative URLs', () => {
    vi.stubGlobal('window', undefined)
    onTestFinished(() => {
      vi.unstubAllGlobals()
    })
    expect(() => getMarkedRequestUrl('//example.com/_telefunc', 'txt')).toThrow('Invalid URL')
  })
})
