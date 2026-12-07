import { afterEach, describe, expect, expectTypeOf, it, onTestFinished, vi } from 'vitest'
import { EventEmitter, getEventListeners, on } from 'node:events'
import type { Readable } from 'node:stream'
import { stringify } from '@brillout/json-serializer/stringify'
import { serve } from './telefunc.js'
import { config } from './serverConfig.js'
import { Abort } from './Abort.js'
import { getContext, provideTelefuncContext } from './context/getContext.js'
import { Hono } from 'hono'
import { Channel } from '../../wire-protocol/channel/server/ServerChannel.js'
import { BroadcastChannel } from '../../wire-protocol/channel/server/ServerBroadcast.js'
import { shield } from './shield.js'
import { registerTelefunction } from './runTelefunc/registryCatalog.js'
import type { Telefunctions } from './runTelefunc/telefunctions.js'
import { Telefunc } from '../../serve/node.js'
import { createClient, type ClientOptions } from '../../client/createClient.js'
import { withContext } from '../../client/withContext.js'
import { close } from '../../client/close.js'
import { abort } from '../../client/abort.js'
import { remoteTelefunctionCall } from '../../client/remoteTelefunctionCall.js'
import { config as clientConfig } from '../../client/clientConfig.js'
import { REQUEST_KIND_REFUSAL, refusalContentType } from '../../wire-protocol/refusal.js'

const { gc } = globalThis as { gc?: () => void }

const call = (body: unknown, telefunctions?: Telefunctions) =>
  serve({
    url: '/_telefunc',
    method: 'POST',
    headers: { 'content-type': 'text/plain', 'x-telefunc-request': 'txt' },
    body: stringify(body),
    telefunctions,
  })

// A client whose fetch() reaches `server` directly.
const fetchFrom =
  (server: Telefunc, requests: Request[] = []) =>
  async (input: string | URL | Request, init?: RequestInit) => {
    const request = new Request(new URL(String(input), 'http://fixture.invalid'), init)
    requests.push(request)
    return (await server.serve({ request }))!
  }

describe('serve({ telefunctions })', () => {
  const telefunctions = {
    getTime: async () => 12345,
    repeat: shield([shield.type.string, shield.type.number], async (text: string, times: number) => text.repeat(times)),
  }

  it('validates arguments with shield(), given its type arguments in either order, and refuses them without', async () => {
    expect(await (await call({ name: 'repeat', args: ['ab', 2] }, telefunctions)).getBody()).toContain('abab')
    const consoleError = vi.spyOn(console, 'error').mockImplementation(() => {})
    onTestFinished(() => consoleError.mockRestore())
    expect((await call({ name: 'repeat', args: [2, BigInt(3)] }, telefunctions)).statusCode).toBe(422)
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
    expect(() => Object.assign(config, { telefuncUrl: '/api/_telefunc' })).toThrow(
      'config.telefuncUrl is a client setting only',
    )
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
  afterEach(() => {
    vi.unstubAllGlobals()
  })

  // The page's fetch() reaches serve() directly.
  const stubPage = (telefunctions: Telefunctions, requests: Request[] = []) => {
    const fetch = vi.fn(async (url: string, init: RequestInit) => {
      const request = new Request(new URL(url, globalThis.location.href), init)
      requests.push(request)
      const res = await serve({ request, telefunctions })
      return new Response(res.getReadableWebStream(), { status: res.statusCode, headers: res.headers })
    })
    vi.stubGlobal('window', globalThis)
    vi.stubGlobal('scrollY', 0)
    vi.stubGlobal('addEventListener', () => {})
    vi.stubGlobal('removeEventListener', () => {})
    vi.stubGlobal('location', { href: 'http://localhost/' })
    vi.stubGlobal('fetch', fetch)
    return fetch
  }

  it('calls the telefunctions passed to serve()', async () => {
    const api = {
      greet: shield([shield.type.string], async (name: string) => `Hello ${name}`),
      async *count() {
        yield 1
        yield 2
      },
    }
    const fetch = stubPage(api)
    const client = createClient<typeof api>({ url: '/_telefunc' })
    expect((client as { then?: unknown }).then).toBe(undefined)
    expect((client as Record<symbol, unknown>)[Symbol.toPrimitive]).toBe(undefined)
    expect(await client.greet('Alice')).toBe('Hello Alice')
    expect(fetch.mock.calls[0]?.[0]).toMatch(/^\/_telefunc\?/)
    for (const counting of [client.count(), await client.count()]) {
      const counted: number[] = []
      for await (const n of counting) counted.push(n)
      expect(counted).toEqual([1, 2])
    }
  })

  it('calls each bound API directly with the supplied context and original results', async () => {
    const fetch = vi.spyOn(globalThis, 'fetch')
    onTestFinished(() => fetch.mockRestore())
    const denied = Abort('denied')
    const bytes = new ReadableStream({
      start(controller) {
        controller.enqueue(Uint8Array.of(65))
        controller.close()
      },
    })
    const telefunctions = {
      greet: async () => getContext<{ greeting: string }>().greeting,
      async ping() {
        return 'first'
      },
      async *numbers() {
        yield 1
        yield 2
      },
      bytes: async () => bytes,
      denied() {
        throw denied
      },
    }
    const first = createClient<typeof telefunctions>()
    const other = { ping: async () => 'second' }
    const second = createClient<typeof other>()
    new Telefunc({ telefunctions, client: first })
    new Telefunc({ telefunctions: other, client: second })

    expect(await provideTelefuncContext({ greeting: 'hello' }, () => first.greet())).toBe('hello')
    expect(await Promise.all([first.ping(), second.ping()])).toEqual(['first', 'second'])
    for (const iterable of [first.numbers(), await first.numbers()]) {
      const values = []
      for await (const number of iterable) values.push(number)
      expect(values).toEqual([1, 2])
    }
    expect(await first.bytes()).toBe(bytes)
    await expect(first.denied()).rejects.toBe(denied)
    await expect(withContext(first.ping, { signal: AbortSignal.abort() })()).rejects.toMatchObject({ name: 'Abort' })
    expect(fetch).not.toHaveBeenCalled()
  })

  it('ends a direct iterator or stream when its call is aborted, unread, before it is returned or during a pending read', async () => {
    const bus = new EventEmitter()
    const listeners = () => bus.listenerCount('update') + bus.listenerCount('error')
    const onBytes = () => {}
    const setup = Promise.withResolvers<void>()
    const telefunctions = {
      updates: async () => on(bus, 'update'),
      // An iterable, unlike an iterator, subscribes only when it is read.
      iterable: async () => ({ [Symbol.asyncIterator]: () => on(bus, 'update') }),
      async *stuck() {
        yield 1
        await new Promise(() => {})
      },
      async lateUpdates() {
        await setup.promise
        return on(bus, 'update')
      },
      async lateStream() {
        await setup.promise
        return new ReadableStream({
          start: () => void bus.on('bytes', onBytes),
          cancel: () => void bus.off('bytes', onBytes),
        })
      },
    }
    const client = createClient<typeof telefunctions>()
    new Telefunc({ telefunctions, client })
    const unread = client.iterable()
    await unread
    expect(listeners()).toBe(0)
    abort(unread)

    const call = client.updates()
    await call
    expect(bus.listenerCount('update')).toBe(1)
    abort(call)
    expect(bus.listenerCount('update')).toBe(0)

    const controller = new AbortController()
    await withContext(client.updates, { signal: controller.signal })()
    expect(bus.listenerCount('update')).toBe(1)
    controller.abort()
    expect(bus.listenerCount('update')).toBe(0)

    const reading = client.updates()
    const pending = (await reading).next()
    abort(reading)
    await expect(pending).rejects.toMatchObject({ name: 'Abort' })
    expect(bus.listenerCount('update')).toBe(0)

    const stuck = client.stuck()
    await (await stuck).next()
    const read = (await stuck).next()
    abort(stuck)
    await expect(read).rejects.toMatchObject({ name: 'Abort' })

    const late = client.lateUpdates()
    const lateStream = client.lateStream()
    abort(late)
    abort(lateStream)
    await expect(late).rejects.toMatchObject({ name: 'Abort' })
    await expect(lateStream).rejects.toMatchObject({ name: 'Abort' })
    setup.resolve()
    await new Promise((resolve) => setTimeout(resolve, 0))
    expect(listeners()).toBe(0)
    expect(bus.listenerCount('bytes')).toBe(0)
  })

  it('ends a pending read of a direct generator once it is closed, whether its source yields later or never', async () => {
    const later = Promise.withResolvers<void>()
    const telefunctions = {
      async *slow() {
        yield 1
        await later.promise
        yield 2
      },
      async *stuck() {
        yield 1
        await new Promise(() => {})
      },
    }
    const client = createClient<typeof telefunctions>()
    new Telefunc({ telefunctions, client })
    const slow = await client.slow()
    await slow.next()
    const slowRead = slow.next()
    await close(slow)
    later.resolve()
    expect(await slowRead).toEqual({ done: true, value: undefined })

    const stuck = await client.stuck()
    await stuck.next()
    const stuckRead = stuck.next()
    await stuck.return(undefined)
    expect(await stuckRead).toEqual({ done: true, value: undefined })
  })

  it('reads a direct database cursor through its async iterator and closes it at the end', async () => {
    // Like a Level cursor: next() resolves to an entry or undefined, and its async iterator closes it.
    const entries = ['book', 'pen']
    let open = true
    const cursor = {
      async next() {
        if (!open) throw new Error('Cursor is closed')
        return entries.shift()
      },
      async *[Symbol.asyncIterator]() {
        try {
          for (let entry = await cursor.next(); entry; entry = await cursor.next()) yield entry
        } finally {
          open = false
        }
      },
    }
    const client = createClient<{ rows: () => Promise<typeof cursor> }>()
    new Telefunc({ telefunctions: { rows: async () => cursor }, client })
    const rows: unknown[] = []
    for await (const row of await client.rows()) rows.push(row)
    expect(rows).toEqual(['book', 'pen'])
    expect(open).toBe(false)
  })

  it.skipIf(!gc)('releases the arguments of an aborted direct call while its result is pending', async () => {
    const pending = Promise.withResolvers<void>()
    const telefunctions = { upload: async (_bytes: Uint8Array) => pending.promise }
    const client = createClient<typeof telefunctions>()
    new Telefunc({ telefunctions, client })
    const refs: WeakRef<Uint8Array>[] = []
    // Its own function, so that no frame of this test keeps the bytes.
    const upload = async () => {
      const bytes = new Uint8Array(1024 * 1024)
      refs.push(new WeakRef(bytes))
      const call = client.upload(bytes)
      abort(call)
      await expect(call).rejects.toMatchObject({ name: 'Abort' })
    }
    for (let i = 0; i < 4; i++) await upload()
    // deref() keeps its target alive until the current job ends, so collect after a tick.
    const live = () => refs.filter((ref) => ref.deref()).length
    for (let i = 0; i < 20 && live() > 0; i++) {
      await new Promise((resolve) => setTimeout(resolve, 25))
      gc!()
    }
    expect(live()).toBe(0)
    pending.resolve()
  })

  it('refuses returning a Channel or BroadcastChannel from a bound in-process call', async () => {
    const telefunctions = {
      direct: async () => new Channel(),
      broadcast: async () => new BroadcastChannel({ key: 'room-1' }),
      file: async () => new File(['ok'], 'note.txt'),
    }
    const client = createClient<typeof telefunctions>()
    new Telefunc({ telefunctions, client })
    await expect(client.direct()).rejects.toThrow('returned a Channel from an in-process')
    await expect(client.broadcast()).rejects.toThrow('returned a Channel from an in-process')
    expect(await (await client.file()).text()).toBe('ok')
  })

  it('sends a bound call over HTTP at a full URL or through a custom fetch, and never in-process at another URL', async () => {
    const telefunctions = { store: async () => 'local' }
    const server = new Telefunc({ telefunctions: { store: async () => 'wire' } })
    const requests: Request[] = []
    const fetch = vi.spyOn(globalThis, 'fetch').mockImplementation(fetchFrom(server, requests))
    onTestFinished(() => fetch.mockRestore())
    const absolute = createClient<typeof telefunctions>({ url: 'http://fixture.invalid/rpc' })
    const custom = createClient<typeof telefunctions>({ url: '//billing-host/billing', fetch: fetchFrom(server) })
    const relative = createClient<typeof telefunctions>({ url: '/one' })
    const otherHost = createClient<typeof telefunctions>({ url: '//billing-host/billing' })
    for (const client of [absolute, custom, relative, otherHost]) new Telefunc({ telefunctions, client })

    expect(await absolute.store()).toBe('wire')
    expect(requests[0]!.url).toMatch(/^http:\/\/fixture\.invalid\/rpc\?/)
    expect(await custom.store()).toBe('wire')
    expect(await relative.store()).toBe('local')
    expect(() => withContext(relative.store, { headers: { authorization: 'secret' } })()).toThrow(
      'Cannot send HTTP `headers`',
    )
    expect(() => withContext(relative.store, { telefuncUrl: '/two' })()).toThrow('There is no HTTP origin')
    expect(() => otherHost.store()).toThrow('There is no HTTP origin')
  })

  it("replaces a client's default header with a more specific one, whatever its case", async () => {
    const api = { meta: async () => 'meta' }
    const requests: Request[] = []
    stubPage(api, requests)
    const client = createClient<typeof api>({ url: '/_telefunc', headers: { 'X-Custom': 'default', 'x-base': 'base' } })
    await withContext(client.meta, { headers: { 'x-custom': 'override' } })()
    expect(requests[0]!.headers.get('x-custom')).toBe('override')
    expect(requests[0]!.headers.get('x-base')).toBe('base')
  })

  it("snapshots a client's headers and keeps live headers for transformed file stubs", async () => {
    const api = { subscribe: shield([shield.type.function], async (_onMessage: unknown) => 'subscribed') }
    const path = '/subscribe.telefunc.ts'
    registerTelefunction(api.subscribe, 'subscribe', path)
    onTestFinished(() => {
      clientConfig.headers = {}
    })
    const isWire = (request: Request) => request.headers.get('x-telefunc-request') === 'sse'
    const fileStub = (...args: unknown[]) => remoteTelefunctionCall(path, 'subscribe', args)
    for (const { subscribe, language } of [
      {
        subscribe: (headers: Record<string, string>) => createClient<typeof api>({ headers }).subscribe,
        language: 'en',
      },
      {
        subscribe: (headers: Record<string, string>) => withContext(createClient<typeof api>().subscribe, { headers }),
        language: 'en',
      },
      {
        subscribe: (headers: Record<string, string>) => {
          clientConfig.headers = headers
          return withContext(fileStub, { headers: {} })
        },
        language: 'fr',
      },
    ]) {
      const requests: Request[] = []
      stubPage(api, requests)
      const headers = { 'x-language': 'en' }
      const subscribed = subscribe(headers)(() => {})
      headers['x-language'] = 'fr'
      expect(await subscribed).toBe('subscribed')
      await vi.waitFor(() => expect(requests.some(isWire)).toBe(true))
      expect(new Set(requests.filter(isWire).map((request) => request.headers.get('x-language')))).toEqual(
        new Set([language]),
      )
    }
  })

  it("gives each method a key naming its client's URL, without its headers", () => {
    type Api = { identify: () => Promise<string>; locate: () => Promise<string> }
    const keyOf = (options: ClientOptions, name: keyof Api = 'identify') =>
      (createClient<Api>(options)[name] as { _key?: string })._key
    expect(keyOf({ url: 'https://a.example/_telefunc', headers: { Authorization: 'Bearer secret' } })).toBe(
      'telefunc:https://a.example/_telefunc:identify',
    )
    expect(keyOf({})).toBe('telefunc:/_telefunc:identify')
    expect(keyOf({}, 'locate')).toBe('telefunc:/_telefunc:locate')
  })

  it('types each method as the server declares it, and telefunctions declared by an interface', () => {
    type Page = { total: number; items: string[]; [Symbol.asyncIterator](): AsyncIterator<string> }
    type Query = PromiseLike<string[]> & AsyncIterable<string> & { exec: () => Promise<string[]> }
    interface Api {
      load(kind: 'count'): Promise<number>
      load(kind: 'rows'): Promise<AsyncIterable<string>>
      rows<T>(entries: T[]): Promise<AsyncIterable<T>>
      page(): Promise<Page>
      bytes(): Promise<ReturnType<typeof Readable.toWeb>>
      pages(): AsyncGenerator<string, string, number>
      version(): Promise<string> & { child: { pid: number } }
      orders(): Query
      then(): Promise<void>
      [Symbol.iterator](): Iterator<unknown>
    }
    const client = createClient<Api>()
    expectTypeOf(client.load).toEqualTypeOf<Api['load']>()
    expectTypeOf(client.rows).toEqualTypeOf<Api['rows']>()
    expectTypeOf(client.page).returns.toEqualTypeOf<Promise<Page>>()
    expectTypeOf(client.bytes).returns.resolves.toHaveProperty('getReader')
    expectTypeOf(client.pages).returns.resolves.toEqualTypeOf<AsyncGenerator<string, string, number>>()
    expectTypeOf(client.version).returns.toEqualTypeOf<Promise<string>>()
    expectTypeOf(client.orders).returns.toEqualTypeOf<Promise<string[]>>()
    expectTypeOf<Extract<keyof typeof client, 'then' | typeof Symbol.iterator>>().toBeNever()
    interface Orders {
      listOrders(): Promise<string[]>
    }
    const typeOnly = () => {
      new Telefunc({ telefunctions: {} as Orders })
      // @ts-expect-error A telefunction returns a promise or an async generator.
      new Telefunc({ telefunctions: { count: () => 1 } })
      // @ts-expect-error A telefunction is a function.
      new Telefunc({ telefunctions: { count: 1 } })
    }
    void typeOnly
  })

  it("passes relative RPC and event-stream requests to a client's fetch outside the browser, ignoring the page's client config", async () => {
    const telefunctions = {
      where: async () => 'wire',
      open: async () => {
        const channel = new Channel<string, string>()
        channel.listen((message) => channel.send(message))
        return channel
      },
    }
    const server = new Telefunc({ telefunctions })
    const app = new Hono()
    app.all('*', async (context) => (await server.serve({ request: context.req.raw })) ?? context.notFound())
    const requests: { input: string; headers: Headers }[] = []
    const fetch = (input: string | URL | Request, init?: RequestInit) => {
      requests.push({ input: String(input), headers: new Headers(init?.headers) })
      return Promise.resolve(app.request(input, init))
    }
    const pageFetch = vi.fn(fetch)
    onTestFinished(() => {
      clientConfig.telefuncUrl = '/_telefunc'
      clientConfig.headers = {}
      clientConfig.fetch = globalThis.fetch
      clientConfig.channel.transports = ['sse', 'ws']
    })
    clientConfig.telefuncUrl = 'http://page.invalid/_telefunc'
    clientConfig.headers = { authorization: 'page' }
    clientConfig.fetch = pageFetch
    clientConfig.channel.transports = ['ws']

    const bound = createClient<typeof telefunctions>()
    new Telefunc({ telefunctions: { ...telefunctions, where: async () => 'direct' }, client: bound })
    expect(await bound.where()).toBe('direct')
    const client = createClient<typeof telefunctions>({ fetch })
    expect(await client.where()).toBe('wire')
    const channel = await client.open()
    try {
      await channel.opened
      const echoed = new Promise((resolve) => channel.listen(resolve))
      await channel.send('echo')
      expect(await echoed).toBe('echo')
    } finally {
      await channel.close()
    }
    expect(pageFetch).not.toHaveBeenCalled()
    expect(requests.some(({ headers }) => headers.get('x-telefunc-request') === 'sse')).toBe(true)
    expect(
      requests.every(({ input, headers }) => input.startsWith('/_telefunc?') && !headers.has('authorization')),
    ).toBe(true)
  })

  it('drops the external abort listener when an isolated extension request has finished', async () => {
    class Datum {}
    const prefix = '!TelefuncSpecDatum:'
    let aborts = 0
    const clientExtension = {
      name: prefix,
      requestTypes: [
        {
          prefix,
          detect: (value: unknown): value is Datum => value instanceof Datum,
          replace: () => ({
            metadata: {},
            close() {},
            abort() {
              aborts++
            },
          }),
        },
      ],
    }
    const serverExtension = {
      name: prefix,
      requestTypes: [{ prefix, revive: () => ({ value: { revived: true }, close() {}, abort() {} }) }],
    }
    clientConfig.extensions.push(clientExtension)
    config.extensions.push(serverExtension)
    onTestFinished(() => {
      clientConfig.extensions.splice(clientConfig.extensions.indexOf(clientExtension), 1)
      config.extensions.splice(config.extensions.indexOf(serverExtension), 1)
    })
    const telefunctions = { echo: shield([shield.type.any], async (_value: Datum) => 'ok') }
    const server = new Telefunc({ telefunctions })
    const controller = new AbortController()
    const { signal } = controller
    const toServer = fetchFrom(server)
    const client = createClient<typeof telefunctions>({
      fetch: async (url, init) => {
        expect(getEventListeners(signal, 'abort')).toHaveLength(1)
        return toServer(url, init)
      },
    })

    expect(await withContext(client.echo, { signal })(new Datum())).toBe('ok')
    expect(getEventListeners(signal, 'abort')).toHaveLength(0)
    controller.abort()
    expect(aborts).toBe(0)
  })

  it.skipIf(!gc)('cancels the stream of an isolated call once the app drops it unread', async () => {
    let cancels = 0
    const telefunctions = {
      bytes: async () =>
        new ReadableStream<Uint8Array>({
          pull: (controller) => controller.enqueue(new Uint8Array(1024)),
          cancel: () => {
            cancels++
          },
        }),
    }
    const client = createClient<typeof telefunctions>({ fetch: fetchFrom(new Telefunc({ telefunctions })) })
    const { signal } = new AbortController()
    const readOne = async () => {
      const reader = (await withContext(client.bytes, { signal })()).getReader()
      await reader.read()
      reader.releaseLock()
    }
    await readOne()
    for (let i = 0; i < 20 && cancels === 0; i++) {
      gc!()
      await new Promise((resolve) => setTimeout(resolve, 25))
    }
    expect(cancels).toBe(1)
    expect(getEventListeners(signal, 'abort')).toHaveLength(0)
  })
})
