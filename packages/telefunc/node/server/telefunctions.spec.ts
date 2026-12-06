import { afterEach, describe, expect, expectTypeOf, it, onTestFinished, vi } from 'vitest'
import { once } from 'node:events'
import { createServer, request as httpRequest, type IncomingMessage, type ServerResponse } from 'node:http'
import { stringify } from '@brillout/json-serializer/stringify'
import { serve } from './telefunc.js'
import { Abort } from './Abort.js'
import { shield } from './shield.js'
import { getContext } from './context/getContext.js'
import { config } from './serverConfig.js'
import { createDeferred } from '../../utils/createDeferred.js'
import { isAsyncGenerator } from '../../utils/isAsyncGenerator.js'
import { ShieldValidationError } from '../../shared/ShieldValidationError.js'
import { delayedString, number, priority, schema, string, trimmed } from './shield/schemas.fixture.js'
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
    repeat: shield(string, number, async (text, times) => text.repeat(times)),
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

  it('validates arguments with shield() given its type arguments', async () => {
    const order = async (sku: string, quantity: number) => `${quantity} ${sku}`
    type Args = Parameters<typeof order>
    const telefunctions = {
      order: shield<Args, Args, typeof order>([shield.type.string, shield.type.number], order),
    }
    expect(await (await call({ file: '', name: 'order', args: ['A', 3] }, telefunctions)).getBody()).toContain('3 A')
    expect((await call({ file: '', name: 'order', args: [3, 'A'] }, telefunctions)).statusCode).toBe(422)
  })

  it('validates the arguments once, and calls the telefunction with what the schemas parsed', async () => {
    const validate = vi.fn(trimmed['~standard'].validate)
    const addTodo = shield({ title: schema<string>(validate), priority }, async (todo) => todo)
    const res = await call({ file: '', name: 'addTodo', args: [{ title: '  hi  ', admin: true }] }, { addTodo })
    expect(await res.getBody()).toContain('{"title":"hi","priority":"low"}')
    expect(validate).toHaveBeenCalledTimes(1)
    const refused = await call({ file: '', name: 'addTodo', args: [{ title: 5 }] }, { addTodo })
    expect([refused.statusCode, await refused.getBody()]).toEqual([422, 'Shield Validation Error'])
  })

  it('parses the arguments once when shield() wraps a telefunction that shield() already wraps', async () => {
    // Like `z.string().transform((s) => 'SKU:' + s)`
    const sku = schema<string>((value) => (typeof value === 'string' ? { value: 'SKU:' + value } : { issues: [] }))
    const catalogId = shield(
      [shield.type.string],
      shield(sku, async (id) => id),
    )
    expect(await catalogId('123')).toBe('SKU:123')
    const res = await call({ file: '', name: 'catalogId', args: ['123'] }, { catalogId })
    expect(await res.getBody()).toContain('"SKU:123"')
  })

  it('runs a decorator that carries over the properties of a shielded telefunction, for a call from a client too', async () => {
    const title = shield([shield.type.string], async (season: string) => season)
    // Like a decorator that copies the callable's properties with `Object.assign()`
    const shout = Object.assign(async (season: string) => (await title(season)).toUpperCase(), title)
    expect(await shout('spring')).toBe('SPRING')
    const res = await call({ file: '', name: 'shout', args: ['spring'] }, { shout })
    expect([res.statusCode, await res.getBody()]).toEqual([200, expect.stringContaining('"SPRING"')])
  })

  it('keeps what a shielded telefunction accepts when shield() narrows it into another telefunction', async () => {
    const title = shield([shield.type.string], async (season: string) => season.toUpperCase())
    const summer = shield([shield.type.const('summer')], title)
    const decoratedTitle = Object.assign(async (season: string) => title(season), title)
    const answer = async (name: string, season: string) => {
      const res = await call({ file: '', name, args: [season] }, { title, summer, decoratedTitle })
      return [res.statusCode, await res.getBody()]
    }
    expect(await answer('title', 'spring')).toEqual([200, expect.stringContaining('"SPRING"')])
    expect(await answer('decoratedTitle', 'spring')).toEqual([200, expect.stringContaining('"SPRING"')])
    expect(await answer('summer', 'spring')).toEqual([422, 'Shield Validation Error'])
    expect(await answer('summer', 'summer')).toEqual([200, expect.stringContaining('"SUMMER"')])
  })

  it('lets a raw telefunction declare its own shield after creating a narrower alias', async () => {
    const rawTitle = async (season: string) => season.toUpperCase()
    const winter = shield([shield.type.const('winter')], rawTitle)
    shield([shield.type.string], rawTitle)
    const answer = async (name: string, season: string) => {
      const res = await call({ file: '', name, args: [season] }, { rawTitle, winter })
      return [res.statusCode, await res.getBody()]
    }
    expect(await answer('winter', 'winter')).toEqual([200, expect.stringContaining('"WINTER"')])
    expect(await answer('winter', 'spring')).toEqual([422, 'Shield Validation Error'])
    expect(await answer('rawTitle', 'spring')).toEqual([200, expect.stringContaining('"SPRING"')])
  })

  it('honors a function-first shield declaration on a wrapper and preserves its aliases', async () => {
    const t = shield.type
    const currency = shield([t.const('EUR')], async (code: string) => code)
    const eurOnly = shield([t.const('EUR')], currency)
    const raw = async (code: string) => code
    const validate = vi.spyOn(trimmed['~standard'], 'validate')
    onTestFinished(() => validate.mockRestore())
    const normalize = shield(trimmed, async (text) => text)
    shield(currency, [t.string])
    shield(raw, [t.string])
    shield(normalize, [t.string])
    const answer = async (name: string, input: string) => {
      const res = await call({ file: '', name, args: [input] }, { currency, eurOnly, raw, normalize })
      return [res.statusCode, await res.getBody()]
    }

    expect(await answer('currency', 'USD')).toEqual([422, 'Shield Validation Error'])
    expect(await answer('currency', 'EUR')).toEqual([200, expect.stringContaining('"EUR"')])
    expect(await answer('raw', 'USD')).toEqual([200, expect.stringContaining('"USD"')])
    expect(await answer('eurOnly', 'USD')).toEqual([422, 'Shield Validation Error'])
    expect(await answer('eurOnly', 'EUR')).toEqual([200, expect.stringContaining('"EUR"')])
    expect(await answer('normalize', '  tea  ')).toEqual([200, '{"ret":"tea"}'])
    expect(validate).toHaveBeenCalledTimes(1)
  })

  it('answers 500 to a validator that throws, and lets validators read getContext()', async () => {
    const consoleError = vi.spyOn(console, 'error').mockImplementation(() => {})
    const throwing = shield(
      schema<string>(() => {
        throw new Error('Validator bug')
      }),
      async () => 'unreachable',
    )
    const failed = await call({ file: '', name: 'throwing', args: ['a'] }, { throwing })
    expect([failed.statusCode, await failed.getBody()]).toEqual([500, 'Internal Server Error'])
    consoleError.mockRestore()
    const greet = shield(
      schema<string>((value) => ({ value: `${value}, ${getContext<{ greeting: string }>().greeting}` })),
      async (text) => text,
    )
    const res = await serve({
      url: '/_telefunc',
      method: 'POST',
      headers: { 'content-type': 'text/plain', 'x-telefunc-request': 'txt' },
      body: stringify({ file: '', name: 'greet', args: ['Alice'] }),
      telefunctions: { greet },
      context: { greeting: 'welcome' },
    })
    expect(await res.getBody()).toContain('Alice, welcome')
  })

  it('lets built-in extension shields read the request context', async () => {
    const extension = {
      name: 'test-request-currency',
      shieldTypes: {
        requestCurrency: (value: unknown) => value === getContext<{ currency: string }>().currency,
      },
    }
    config.extensions.push(extension)
    onTestFinished(() => {
      config.extensions.splice(config.extensions.indexOf(extension), 1)
      Reflect.deleteProperty(shield.type, 'requestCurrency')
    })
    const { requestCurrency } = shield.type as typeof shield.type & { requestCurrency: string }
    const quote = async (currency: string) => `priced in ${currency}`
    const price = shield(trimmed, shield([requestCurrency], quote))
    for (const [name, input] of [
      ['price', ' EUR '],
      ['quote', 'EUR'],
    ] as const) {
      const res = await serve({
        url: '/_telefunc',
        method: 'POST',
        headers: { 'content-type': 'text/plain', 'x-telefunc-request': 'txt' },
        body: stringify({ file: '', name, args: [input] }),
        telefunctions: { price, quote },
        context: { currency: 'EUR' },
      })
      expect([res.statusCode, await res.getBody()], name).toEqual([200, expect.stringContaining('priced in EUR')])
    }
  })

  it.each([
    { outer: 'no shield', wrap: (inner: (text: string) => Promise<string>) => inner },
    { outer: 'shield.type', wrap: (inner: (text: string) => Promise<string>) => shield([shield.type.string], inner) },
  ])(
    'ends the call of a client that leaves during validation, without running the telefunction, under $outer',
    async ({ wrap }) => {
      const validating = createDeferred<void>()
      const validated = createDeferred<void>()
      const closed = vi.fn()
      const handler = vi.fn(async () => 'ran')
      const slow = wrap(
        shield(
          schema<string>(async (value) => {
            getContext().onClose(closed)
            validating.resolve()
            await validated.promise
            return { value: String(value) }
          }),
          handler,
        ),
      )
      const leave = new AbortController()
      const request = new Request('http://localhost/_telefunc', {
        method: 'POST',
        headers: { 'content-type': 'text/plain', 'x-telefunc-request': 'txt' },
        body: stringify({ file: '', name: 'slow', args: ['a'] }),
        signal: leave.signal,
      })
      const answered = serve({ request, telefunctions: { slow } })
      await validating.promise
      leave.abort()
      expect((await answered).statusCode).toBe(422)
      expect(closed).toHaveBeenCalledTimes(1)
      validated.resolve()
      await new Promise((resolve) => setTimeout(resolve, 10))
      expect(handler).not.toHaveBeenCalled()
    },
  )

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
      greet: shield(string, async (name) => `Hello ${name}`),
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

  it('streams a promise from a shielded call in a response', async () => {
    const fetchSummary = shield(trimmed, async (id) => ({ id, title: 'Summary ' + id }))
    const fetchSummaryTypes = shield([shield.type.string], async (id) => ({ id }))
    const fetchFromCache = shield(trimmed, (id) => Promise.resolve({ id }))
    const api = {
      dashboard: async () => ({ immediate: 'ok', summary: fetchSummary(' 42 ') }),
    }
    stubPage(api)
    const result = await createClient<typeof api>().dashboard()
    expect(result.immediate).toBe('ok')
    expect(await result.summary).toEqual({ id: '42', title: 'Summary 42' })

    expect(isAsyncGenerator(fetchSummary(' 42 '))).toBe(false)
    const invalid = fetchSummaryTypes(123 as never)
    await expect(invalid).rejects.toBeInstanceOf(ShieldValidationError)
    expect(isAsyncGenerator(invalid)).toBe(false)
    const fromCache = fetchFromCache(' 42 ')
    expect(isAsyncGenerator(fromCache)).toBe(false)
    expect(await fromCache).toEqual({ id: '42' })
  })

  it('streams a promise from a layered shield around an async handler', async () => {
    const orderSummary = shield([shield.type.string], async (id) => 'Order ' + id)
    const fetchSummary = shield(delayedString, orderSummary)
    const api = { dashboard: async () => ({ summary: fetchSummary('42') }) }
    stubPage(api)
    const result = await createClient<typeof api>().dashboard()
    expect(await result.summary).toBe('Order 42')
    expect(isAsyncGenerator(fetchSummary('42'))).toBe(false)
  })

  it('streams a promise from a promise factory with an async schema', async () => {
    const fetchSummary = shield(delayedString, (id) => Promise.resolve({ id }))
    const api = { dashboard: async () => ({ summary: fetchSummary('42') }) }
    stubPage(api)
    const result = await createClient<typeof api>().dashboard()
    expect(await result.summary).toEqual({ id: '42' })
  })

  it('streams an async generator with an async schema', async () => {
    const countOrder = shield([shield.type.string], async function* (id) {
      yield id
      yield 'done'
    })
    const count = shield(delayedString, countOrder)
    const api = { dashboard: async () => ({ stream: count('42') }) }
    stubPage(api)
    const { stream } = await createClient<typeof api>().dashboard()
    const values: string[] = []
    for await (const value of stream) values.push(value)
    expect(values).toEqual(['42', 'done'])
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
    const onMessage = schema<() => void>((value) =>
      typeof value === 'function' ? { value: value as () => void } : { issues: [{ message: 'Expected a function' }] },
    )
    const api = { subscribe: shield(onMessage, async (_onMessage) => 'subscribed') }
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

  it('sends a File and a Blob to a telefunction that validates them', async () => {
    const api = {
      upload: shield(
        { title: string, file: shield.type.file },
        shield.type.blob,
        async ({ title, file }, blob) => `${title}:${file.name}:${await file.text()}:${await blob.text()}`,
      ),
    }
    const telefunc = new Telefunc({ telefunctions: api })
    const server = createServer(async (req, res) => {
      if (!(await telefunc.serve({ req, res }))) res.writeHead(404).end()
    })
    onTestFinished(() => new Promise<void>((resolve) => server.close(() => resolve())))
    server.listen(0, '127.0.0.1')
    await once(server, 'listening')
    const { port } = server.address() as { port: number }
    const url = `http://127.0.0.1:${port}/_telefunc`
    vi.stubGlobal('window', { scrollY: 0, location: { href: url }, fetch, addEventListener() {} })
    const client = createClient<typeof api>({ url })
    const uploaded = client.upload({ title: 'notes', file: new File(['alpha'], 'file.txt') }, new Blob(['beta']))
    expect(await uploaded).toBe('notes:file.txt:alpha:beta')
    await expect(client.upload({ title: 'notes', file: new Blob(['alpha']) as File }, new Blob([]))).rejects.toThrow(
      'Shield Validation Error',
    )
  })

  it('types the calls of shielded telefunctions with what their schemas accept', () => {
    const api = {
      addTodo: shield({ title: trimmed, priority }, async (todo) => todo),
      search: shield(delayedString, async function* (query) {
        yield query.length
      }),
    }
    const client = createClient<typeof api>()
    expectTypeOf(client.addTodo).parameters.toEqualTypeOf<[{ title: string; priority?: 'low' | 'high' | undefined }]>()
    expectTypeOf(client.addTodo).returns.toEqualTypeOf<Promise<{ title: string; priority: 'low' | 'high' }>>()
    type Unshielded = { search: (query: string) => AsyncGenerator<number, void, any> }
    expectTypeOf(client.search).toEqualTypeOf<ReturnType<typeof createClient<Unshielded>>['search']>()
  })

  it('requires binding shielded methods that need a receiver', () => {
    const service = {
      prefix: 'Dr. ',
      async greetWithPrefix(this: { prefix: string }, name: string) {
        return this.prefix + name
      },
    }
    const api = {
      greetUndefined: shield(string, async function (this: { prefix: string } | undefined, name) {
        return (this === undefined ? 'Hello ' : this.prefix) + name
      }),
      greetWithPrefix: shield(string, service.greetWithPrefix),
      boundGreet: shield(string, service.greetWithPrefix.bind(service)),
    }
    const client = createClient<typeof api>()
    expectTypeOf(() => client.boundGreet('Ada')).returns.toEqualTypeOf<Promise<string>>()
    // @ts-expect-error An unbound method requires a receiver
    expectTypeOf(() => client.greetWithPrefix('Ada')).returns.toEqualTypeOf<Promise<string>>()
    // @ts-expect-error RPC passes null as the receiver
    expectTypeOf(() => client.greetUndefined('Ada')).returns.toEqualTypeOf<Promise<string>>()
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
