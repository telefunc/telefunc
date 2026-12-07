import { afterEach, describe, expect, expectTypeOf, it, onTestFinished, vi } from 'vitest'
import { EventEmitter, getEventListeners, on, once } from 'node:events'
import { createServer, request as httpRequest, type IncomingMessage, type ServerResponse } from 'node:http'
import { Readable } from 'node:stream'
import { finished } from 'node:stream/promises'
import { stringify } from '@brillout/json-serializer/stringify'
import { serve } from './telefunc.js'
import { config } from './serverConfig.js'
import { Abort } from './Abort.js'
import { getContext, provideTelefuncContext } from './context/getContext.js'
import { Hono } from 'hono'
import { Channel } from '../../wire-protocol/channel/server/ServerChannel.js'
import { shield } from './shield.js'
import { registerTelefunction } from './runTelefunc/registryCatalog.js'
import type { Telefunctions } from './runTelefunc/valueCatalog.js'
import { Telefunc } from '../../serve/node.js'
import { createClient, type ClientOptions } from '../../client/createClient.js'
import { withContext } from '../../client/withContext.js'
import { close } from '../../client/close.js'
import { abort } from '../../client/abort.js'
import { remoteTelefunctionCall } from '../../client/remoteTelefunctionCall.js'
import { getHttpBaseUrl } from '../../utils/getHttpBaseUrl.js'
import { config as clientConfig } from '../../client/clientConfig.js'
import { REQUEST_KIND_REFUSAL, refusalContentType } from '../../wire-protocol/refusal.js'
import { getMarkedRequestUrl } from '../../wire-protocol/wire/requestKind.js'

const { gc } = globalThis as { gc?: () => void }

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
    expect(res.err).toMatchObject({ message: expect.stringContaining('throw new Error("Symbol(failure)")') })
  })

  it('returns the completed response when onClose throws a null-prototype object', async () => {
    const consoleError = vi.spyOn(console, 'error').mockImplementation(() => {})
    onTestFinished(() => consoleError.mockRestore())
    const res = await call(
      { file: '', name: 'cleanup', args: [] },
      {
        cleanup: async () => {
          getContext().onClose(() => {
            throw Object.create(null)
          })
          return 'complete'
        },
      },
    )
    expect(res.statusCode).toBe(200)
    expect(await res.getBody()).toContain('"complete"')
    expect(consoleError).toHaveBeenCalled()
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

  it('serves to each instance its own telefunctions at the URL it is mounted on, and a registered file by its path', async () => {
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
    const fetch = vi.fn(async (url: string, init: RequestInit) => {
      const request = new Request(new URL(url, globalThis.location.href), init)
      requests.push(request)
      const res = await serve({ request, telefunctions })
      return new Response(res.getReadableWebStream(), { status: res.statusCode, headers: res.headers })
    })
    vi.stubGlobal('window', globalThis)
    vi.stubGlobal('scrollY', 0)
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
    expect(await client.greet('Alice')).toBe('Hello Alice')
    expect(fetch.mock.calls[0]?.[0]).toMatch(/^\/_telefunc\?/)
    const counted: number[] = []
    for await (const n of client.count()) counted.push(n)
    expect(counted).toEqual([1, 2])
    const awaitCounted: number[] = []
    for await (const n of await client.count()) awaitCounted.push(n)
    expect(awaitCounted).toEqual([1, 2])
  })

  it('calls each bound API directly with the supplied context and original results', async () => {
    const fetch = vi.spyOn(globalThis, 'fetch')
    onTestFinished(() => fetch.mockRestore())
    const denied = Abort('denied')
    const telefunctions = {
      greet: async () => getContext<{ greeting: string }>().greeting,
      async ping() {
        return 'first'
      },
      async *numbers() {
        yield 1
        yield 2
      },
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
    await expect(first.denied()).rejects.toBe(denied)
    await expect(withContext(first.ping, { signal: AbortSignal.abort() })()).rejects.toMatchObject({ name: 'Abort' })
    expect(fetch).not.toHaveBeenCalled()
  })

  it('returns a native ReadableStream from a direct call', async () => {
    const source = new ReadableStream({
      start(controller) {
        controller.enqueue(Uint8Array.of(65))
        controller.close()
      },
    })
    const telefunctions = { bytes: async () => source }
    const client = createClient<typeof telefunctions>()
    new Telefunc({ telefunctions, client })
    const stream = await client.bytes()
    expect(stream).toBe(source)
    const reader = stream.getReader()
    expect(await reader.read()).toEqual({ value: Uint8Array.of(65), done: false })
    expect(await reader.read()).toEqual({ value: undefined, done: true })
    reader.releaseLock()
  })

  it('uses the direct call context when pulling and closing its generator', async () => {
    const greetings: string[] = []
    const greeting = () => getContext<{ greeting: string }>().greeting
    const telefunctions = {
      rows() {
        const rows = (async function* () {
          try {
            yield greeting()
          } finally {
            await new Promise((resolve) => setTimeout(resolve))
            greetings.push('closed')
          }
        })()
        const finish = rows.return.bind(rows)
        rows.return = (value) => {
          greetings.push(greeting())
          return finish(value)
        }
        return rows
      },
    }
    const client = createClient<typeof telefunctions>()
    new Telefunc({ telefunctions, client })
    const rows = await provideTelefuncContext({ greeting: 'Ada' }, () => client.rows())
    expect(await rows.next()).toEqual({ value: 'Ada', done: false })
    await close(rows)
    expect(greetings).toEqual(['Ada', 'closed'])
  })

  it('closes an unread direct generator and waits for its cleanup', async () => {
    const cleanups: string[] = []
    const telefunctions = {
      async rows() {
        const rows = (async function* () {
          try {
            yield 'header'
            yield 'row'
          } finally {
            await new Promise((resolve) => setTimeout(resolve))
            cleanups.push('closed')
          }
        })()
        await rows.next()
        return rows
      },
    }
    const client = createClient<typeof telefunctions>()
    new Telefunc({ telefunctions, client })
    await close(await client.rows())
    expect(cleanups).toEqual(['closed'])
    await close(client.rows())
    expect(cleanups).toEqual(['closed', 'closed'])
  })

  it('closes a direct generator while a pull waits for its next value', async () => {
    const bus = new EventEmitter()
    const telefunctions = { updates: async () => on(bus, 'update') }
    const client = createClient<typeof telefunctions>()
    new Telefunc({ telefunctions, client })
    const updates = await client.updates()
    const pending = updates.next()
    await close(updates)
    expect(bus.listenerCount('update')).toBe(0)
    expect(await pending).toEqual({ value: undefined, done: true })
  })

  it('unsubscribes a direct iterator closed through its call or returned during a pending read', async () => {
    const bus = new EventEmitter()
    const telefunctions = { updates: async () => on(bus, 'update') }
    const client = createClient<typeof telefunctions>()
    new Telefunc({ telefunctions, client })
    await close(client.updates())
    expect(bus.listenerCount('update')).toBe(0)

    const updates = await client.updates()
    const pending = updates.next()
    const returned = updates.return!(undefined)
    expect(bus.listenerCount('update')).toBe(0)
    expect(await Promise.all([pending, returned])).toEqual([
      { value: undefined, done: true },
      { value: undefined, done: true },
    ])
  })

  it('unsubscribes a direct iterator when a Node stream reading it is destroyed, unread or during a pending read', async () => {
    const bus = new EventEmitter()
    const telefunctions = { updates: async () => on(bus, 'update') }
    const client = createClient<typeof telefunctions>()
    new Telefunc({ telefunctions, client })
    const listeners = () => bus.listenerCount('update') + bus.listenerCount('error')

    const unread = Readable.from(await client.updates())
    expect(listeners()).toBe(2)
    unread.destroy(new Error('downstream closed'))
    await expect(finished(unread)).rejects.toThrow('downstream closed')
    expect(listeners()).toBe(0)

    const reading = Readable.from(await client.updates())
    const first = once(reading, 'data')
    bus.emit('update', 1)
    expect(await first).toEqual([[1]])
    await new Promise((resolve) => setTimeout(resolve, 0))
    reading.destroy(new Error('downstream closed'))
    await expect(finished(reading)).rejects.toThrow('downstream closed')
    expect(listeners()).toBe(0)
  })

  it('ends a direct iterator or stream when its call is aborted, unread, before it is returned or during a pending read', async () => {
    const bus = new EventEmitter()
    const onBytes = () => {}
    const setup = Promise.withResolvers<void>()
    const failedSetup = Promise.withResolvers<void>()
    const telefunctions = {
      updates: async () => on(bus, 'update'),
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
      async lateFailure() {
        await failedSetup.promise
        throw new Error('Setup failed')
      },
      async *stuck() {
        yield 1
        await new Promise(() => {})
      },
    }
    const client = createClient<typeof telefunctions>()
    new Telefunc({ telefunctions, client })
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

    const late = client.lateUpdates()
    const lateStream = client.lateStream()
    abort(late)
    abort(lateStream)
    await expect(late).rejects.toMatchObject({ name: 'Abort' })
    await expect(lateStream).rejects.toMatchObject({ name: 'Abort' })
    setup.resolve()
    await new Promise((resolve) => setTimeout(resolve, 0))
    expect(bus.listenerCount('update') + bus.listenerCount('error')).toBe(0)
    expect(bus.listenerCount('bytes')).toBe(0)

    const unhandledRejection = vi.fn()
    process.on('unhandledRejection', unhandledRejection)
    onTestFinished(() => {
      process.off('unhandledRejection', unhandledRejection)
    })
    const failing = client.lateFailure()
    abort(failing)
    await expect(failing).rejects.toMatchObject({ name: 'Abort' })
    failedSetup.resolve()
    await new Promise((resolve) => setTimeout(resolve, 0))
    expect(unhandledRejection).not.toHaveBeenCalled()

    const stuck = client.stuck()
    await (await stuck).next()
    const read = (await stuck).next()
    abort(stuck)
    await expect(read).rejects.toMatchObject({ name: 'Abort' })
  })

  it.skipIf(!gc)('unsubscribes a direct iterable once the app drops it half read', async () => {
    const bus = new EventEmitter()
    const telefunctions = { updates: async () => ({ [Symbol.asyncIterator]: () => on(bus, 'update') }) }
    const client = createClient<typeof telefunctions>()
    new Telefunc({ telefunctions, client })
    const readOne = async () => {
      const updates = (await client.updates())[Symbol.asyncIterator]()
      const next = updates.next()
      bus.emit('update', 1)
      expect(await next).toEqual({ value: [1], done: false })
    }
    await readOne()
    expect(bus.listenerCount('update')).toBe(1)
    for (let i = 0; i < 20 && bus.listenerCount('update') > 0; i++) {
      gc!()
      await new Promise((resolve) => setTimeout(resolve, 25))
    }
    expect(bus.listenerCount('update')).toBe(0)
  })

  it.skipIf(!gc)('releases the arguments of an aborted direct call while its result is pending', async () => {
    const pending = Promise.withResolvers<void>()
    const telefunctions = { upload: async (_bytes: Uint8Array) => pending.promise }
    const client = createClient<typeof telefunctions>()
    new Telefunc({ telefunctions, client })
    const refs: WeakRef<Uint8Array>[] = []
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

  it('subscribes to a direct async iterable only when it is read', async () => {
    const bus = new EventEmitter()
    const listeners = () => bus.listenerCount('update') + bus.listenerCount('error')
    let subscriptions = 0
    const telefunctions = {
      async updates() {
        return {
          [Symbol.asyncIterator]: () => {
            subscriptions++
            return on(bus, 'update')
          },
        }
      },
    }
    const client = createClient<typeof telefunctions>()
    new Telefunc({ telefunctions, client })
    const controller = new AbortController()
    const updates = withContext(client.updates, { signal: controller.signal })
    for (let i = 0; i < 16; i++) await updates()
    expect(listeners()).toBe(0)
    controller.abort()
    expect(listeners()).toBe(0)
    await close(await client.updates())
    expect(subscriptions).toBe(0)
    const reading = await client.updates()
    const pending = reading[Symbol.asyncIterator]().next()
    expect(listeners()).toBe(2)
    await close(reading)
    expect(listeners()).toBe(0)
    expect(await pending).toEqual({ value: undefined, done: true })
    expect(subscriptions).toBe(1)
  })

  it('reads a direct database cursor through its async iterator and closes it at the end', async () => {
    // Like a Level cursor: next() resolves to an entry or undefined, and its async iterator closes it.
    const entries = [
      ['order/42', 'book'],
      ['order/43', 'pen'],
    ]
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
    const telefunctions = { rows: async () => cursor }
    const client = createClient<typeof telefunctions>()
    new Telefunc({ telefunctions, client })
    const rows: unknown[] = []
    for await (const row of await client.rows()) rows.push(row)
    expect(rows).toEqual([
      ['order/42', 'book'],
      ['order/43', 'pen'],
    ])
    await expect(cursor.next()).rejects.toThrow('Cursor is closed')
  })

  it('types telefunctions as async functions, declared by an interface too, and refuses a sync one', async () => {
    interface Orders {
      listOrders(): Promise<string[]>
    }
    const orders: Orders = { listOrders: async () => ['order'] }
    const client = createClient<Orders>()
    new Telefunc({ telefunctions: orders, client })
    expect(await client.listOrders()).toEqual(['order'])
    const typeOnly = () => {
      void serve({ request: new Request('http://localhost/_telefunc'), telefunctions: orders })
      // @ts-expect-error A telefunction returns a promise or an async generator.
      new Telefunc({ telefunctions: { count: () => 1 } })
      // @ts-expect-error A telefunction is a function.
      new Telefunc({ telefunctions: { count: 1 } })
    }
    void typeOnly

    const sync = { count: (() => 1) as unknown as () => Promise<number> }
    const syncClient = createClient<typeof sync>()
    new Telefunc({ telefunctions: sync, client: syncClient })
    await expect(syncClient.count()).rejects.toThrow('count() (`telefunctions`) did not return a promise')
  })

  it('rejects headers and inherited methods on a bound direct call', async () => {
    const telefunctions = { ping: async () => 'pong' }
    const client = createClient<typeof telefunctions>({ headers: { authorization: 'secret' } })
    new Telefunc({ telefunctions, client })
    expect(() => client.ping()).toThrow('Cannot send HTTP `headers`')

    const plain = createClient<typeof telefunctions>()
    new Telefunc({ telefunctions, client: plain })
    expect(() => withContext(plain.ping, { headers: { authorization: 'secret' } })()).toThrow(
      'Cannot send HTTP `headers`',
    )
    expect(() => (plain as unknown as { toString: () => unknown }).toString()).toThrow('No in-process telefunction')
  })

  it('sends bound calls through the HTTP handler when a URL or custom fetch is given', async () => {
    const telefunctions = { ping: async () => 'local' }
    const server = new Telefunc({ telefunctions: { ping: async () => 'wire' } })
    const requests: string[] = []
    const handler = async (input: Parameters<typeof globalThis.fetch>[0], init?: RequestInit) => {
      requests.push(String(input))
      const request = new Request(new URL(String(input), 'http://fixture.invalid'), init)
      return (await server.serve({ request }))!
    }
    const absolute = createClient<typeof telefunctions>({ url: 'http://fixture.invalid/rpc' })
    const custom = createClient<typeof telefunctions>({ fetch: handler })
    new Telefunc({ telefunctions, client: absolute })
    new Telefunc({ telefunctions, client: custom })
    const fetch = vi.spyOn(globalThis, 'fetch').mockImplementation(handler)
    onTestFinished(() => fetch.mockRestore())

    expect(await absolute.ping()).toBe('wire')
    expect(await custom.ping()).toBe('wire')
    expect(requests[0]).toMatch(/^http:\/\/fixture\.invalid\/rpc\?/)
    expect(requests[1]).toMatch(/^\/_telefunc\?/)
  })

  it('calls a bound client only at its own URL', async () => {
    const telefunctions = { store: async () => 'north' }
    const api = createClient<typeof telefunctions>({ url: '/one' })
    new Telefunc({ telefunctions, client: api })
    expect(await api.store()).toBe('north')
    expect(await withContext(api.store, { telefuncUrl: '/one' })()).toBe('north')
    expect(() => withContext(api.store, { telefuncUrl: '/two' })()).toThrow('There is no HTTP origin')
  })

  it('never calls a bound client locally at a URL naming another host', async () => {
    const telefunctions = { store: async () => 'storefront' }
    const remote = createClient<typeof telefunctions>({ url: '//billing-host/billing' })
    new Telefunc({ telefunctions, client: remote })
    expect(() => remote.store()).toThrow('There is no HTTP origin')
    expect(() => remote.store()).not.toThrow('new Telefunc')
    expect(() => withContext(remote.store, { telefuncUrl: '//billing-host/billing' })()).toThrow(
      'There is no HTTP origin',
    )

    const billing = new Telefunc({ telefunctions: { store: async () => 'billing' } })
    const requests: string[] = []
    const fetch = async (input: Parameters<typeof globalThis.fetch>[0], init?: RequestInit) => {
      requests.push(String(input))
      return (await billing.serve({ request: new Request(new URL(String(input), 'http://page.invalid'), init) }))!
    }
    const custom = createClient<typeof telefunctions>({ url: '//billing-host/billing', fetch })
    new Telefunc({ telefunctions, client: custom })
    expect(await custom.store()).toBe('billing')
    expect(await withContext(custom.store, { telefuncUrl: '//billing-host/billing' })()).toBe('billing')
    expect(requests).toHaveLength(2)
    expect(requests.every((input) => input.startsWith('//billing-host/billing?'))).toBe(true)
  })

  it('caches a typed client method by name outside a browser', () => {
    interface InterfaceApi {
      identify(): Promise<string>
      then(): Promise<void>
      [Symbol.iterator](): Iterator<unknown>
    }
    const client = createClient<InterfaceApi>({ url: '/api', headers: { 'X-Units': 'metric' } })
    expectTypeOf(client.identify).returns.toEqualTypeOf<Promise<string>>()
    expectTypeOf<keyof typeof client>().toEqualTypeOf<'identify'>()
    expect(client.identify).toBe(client.identify)
    expect(client.identify.name).toBe('identify')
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

  it('reads no symbol as a telefunction', () => {
    const client = createClient() as Record<symbol, unknown>
    expect(client[Symbol.iterator]).toBe(undefined)
    expect(client[Symbol.toPrimitive]).toBe(undefined)
  })

  it('gives each method a key containing only its name', () => {
    type Api = { identify: () => Promise<string>; locate: () => Promise<string> }
    const keyOf = (options: ClientOptions, name: keyof Api = 'identify') =>
      (createClient<Api>(options)[name] as { _key?: string })._key
    expect(keyOf({ url: 'https://a.example/_telefunc', headers: { Authorization: 'Bearer secret' } })).toBe(
      'telefunc:client:identify',
    )
    expect(keyOf({})).toBe('telefunc:client:identify')
    expect(keyOf({}, 'locate')).toBe('telefunc:client:locate')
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

  it('types overloaded, generic, iterable and stream results as the server declares them', () => {
    type Page = { total: number; items: string[]; [Symbol.asyncIterator](): AsyncIterator<string> }
    type Api = {
      load(kind: 'count'): Promise<number>
      load(kind: 'rows'): Promise<AsyncIterable<string>>
      rows<T>(entries: T[]): Promise<AsyncIterable<T>>
      page(): Promise<Page>
      bytes(): Promise<ReturnType<typeof Readable.toWeb>>
      pages(): AsyncGenerator<string, string, number>
    }
    const client = createClient<Api>()
    expectTypeOf(client.load).toEqualTypeOf<Api['load']>()
    expectTypeOf(client.rows).toEqualTypeOf<Api['rows']>()
    expectTypeOf(client.page).returns.toEqualTypeOf<Promise<Page>>()
    expectTypeOf(client.bytes).returns.resolves.toHaveProperty('getReader')
    expectTypeOf(client.pages).returns.resolves.toEqualTypeOf<AsyncGenerator<string, string, number>>()
  })

  it("passes relative RPC and event-stream requests to a client's fetch outside the browser", async () => {
    const telefunctions = {
      ping: async () => 'pong',
      open: async () => {
        const channel = new Channel<string, string>()
        channel.listen((message) => channel.send(message))
        return channel
      },
    }
    const server = new Telefunc({ telefunctions })
    const app = new Hono()
    app.all('*', async (context) => (await server.serve({ request: context.req.raw })) ?? context.notFound())
    const requests: { input: string; kind: string | null }[] = []
    const client = createClient<typeof telefunctions>({
      fetch: (input, init) => {
        requests.push({ input: String(input), kind: new Headers(init?.headers).get('x-telefunc-request') })
        return Promise.resolve(app.request(input, init))
      },
    })
    expect(await client.ping()).toBe('pong')
    const channel = await client.open()
    try {
      await channel.opened
      const echoed = new Promise((resolve) => channel.listen(resolve))
      await channel.send('echo')
      expect(await echoed).toBe('echo')
    } finally {
      await channel.close()
    }
    expect(requests.some(({ kind }) => kind === 'sse')).toBe(true)
    expect(requests.every(({ input }) => input.startsWith('/_telefunc?'))).toBe(true)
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
    const telefunctions = { echo: shield([{ revived: shield.type.const(true) }], async (_value: Datum) => 'ok') }
    const server = new Telefunc({ telefunctions })
    const controller = new AbortController()
    const { signal } = controller
    const client = createClient<typeof telefunctions>({
      fetch: async (url, init) => {
        expect(getEventListeners(signal, 'abort')).toHaveLength(1)
        return (await server.serve({ request: new Request(new URL(String(url), 'http://fixture.invalid'), init) }))!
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
    const server = new Telefunc({ telefunctions })
    const client = createClient<typeof telefunctions>({
      fetch: async (url, init) =>
        (await server.serve({ request: new Request(new URL(String(url), 'http://fixture.invalid'), init) }))!,
    })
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

  it('refuses returning cached channels inside the result of a direct call', async () => {
    const { BroadcastChannel } = await import('../../wire-protocol/channel/server/ServerBroadcast.js')
    const feed = new Channel()
    const room = new BroadcastChannel({ key: 'room-2' })
    let reads = 0
    const telefunctions = {
      feed: async () => [{ channel: feed.client }],
      room: async () => new Map([['room', new Set([room])]]),
      summary: async () => ({
        get total() {
          reads++
          return 1
        },
      }),
    }
    const client = createClient<typeof telefunctions>()
    new Telefunc({ telefunctions, client })
    await expect(client.feed()).rejects.toThrow()
    await expect(client.room()).rejects.toThrow()
    await client.summary()
    expect(reads).toBe(0)
  })

  it('rejects an invalid Telefunc URL when wrapping a call with context', () => {
    const { ping } = createClient<{ ping: () => Promise<string> }>()
    expect(() => withContext(ping, { telefuncUrl: 'relative-without-slash' })).toThrow()
  })

  it('uses an HTTP document base for relative URLs, with location as fallback', () => {
    vi.stubGlobal('location', { href: 'http://page.example/' })
    vi.stubGlobal('document', { baseURI: 'https://api.example/assets/' })
    expect(getHttpBaseUrl()).toBe('https://api.example/assets/')
    vi.stubGlobal('document', { baseURI: 'about:blank' })
    expect(getHttpBaseUrl()).toBe('http://page.example/')
    vi.stubGlobal('document', undefined)
    expect(getHttpBaseUrl()).toBe('http://page.example/')
  })

  it('refuses returning a Channel or BroadcastChannel from a bound in-process call', async () => {
    const { BroadcastChannel } = await import('../../wire-protocol/channel/server/ServerBroadcast.js')
    const telefunctions = {
      direct: async () => new Channel(),
      nested: async () => ({ channel: new Channel() }),
      broadcast: async () => new BroadcastChannel({ key: 'room-1' }),
      file: async () => new File(['ok'], 'note.txt'),
    }
    const client = createClient<typeof telefunctions>()
    new Telefunc({ telefunctions, client })
    await expect(client.direct()).rejects.toThrow('returned a Channel from an in-process')
    await expect(client.nested()).rejects.toThrow('returned a Channel from an in-process')
    await expect(client.broadcast()).rejects.toThrow('returned a Channel from an in-process')
    expect(await (await client.file()).text()).toBe('ok')
  })

  it("ignores the page's client config", async () => {
    const telefunctions = {
      where: async () => 'wire',
      open: async () => {
        const channel = new Channel<string, string>()
        channel.listen((message) => channel.send(message))
        return channel
      },
    }
    const server = new Telefunc({ telefunctions })
    const requests: { url: string; headers: Headers }[] = []
    const fetch = async (input: Parameters<typeof globalThis.fetch>[0], init?: RequestInit) => {
      requests.push({ url: String(input), headers: new Headers(init?.headers) })
      return (await server.serve({ request: new Request(new URL(String(input), 'http://fixture.invalid'), init) }))!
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
      const echoed = new Promise((resolve) => channel.listen(resolve))
      await channel.send('echo')
      expect(await echoed).toBe('echo')
    } finally {
      await channel.close()
    }
    expect(pageFetch).not.toHaveBeenCalled()
    expect(requests.some(({ headers }) => headers.get('x-telefunc-request') === 'sse')).toBe(true)
    expect(requests.every(({ url, headers }) => url.startsWith('/_telefunc?') && !headers.has('authorization'))).toBe(
      true,
    )
  })
})

describe('getMarkedRequestUrl()', () => {
  it('marks a root-relative URL', () => {
    expect(getMarkedRequestUrl('/_telefunc?existing=1#fragment', 'txt')).toBe(
      '/_telefunc?existing=1&_telefunc=txt#fragment',
    )
  })

  it('replaces duplicate request markers and keeps the remaining URL', () => {
    expect(getMarkedRequestUrl('/_telefunc?existing=1&_telefunc=ws&%5Ftelefunc=bin#fragment', 'txt')).toBe(
      '/_telefunc?existing=1&_telefunc=txt#fragment',
    )
  })
})
