import { describe, expect, expectTypeOf, it, onTestFinished, vi } from 'vitest'
import { stringify } from '@brillout/json-serializer/stringify'
import { serve } from './telefunc.js'
import { shield } from './shield.js'
import { delayedString, priority, schema, trimmed } from './shield/schemas.fixture.js'
import type { Telefunctions } from './runTelefunc/telefunctions.js'
import { Telefunc } from '../../serve/node.js'
import { getContext, provideTelefuncContext } from './context/getContext.js'
import { createClient } from '../../client/createClient.js'
import { withContext } from '../../client/withContext.js'
import { close } from '../../client/close.js'
import { abort } from '../../client/abort.js'
import { Session } from '../../wire-protocol/channel/client/Session.js'
import type { CloudflareOptions } from '../../serve/cloudflare.js'
import type { StandardSchemaV1 } from './shield/standardSchema.js'
import { ShieldValidationError } from '../../shared/ShieldValidationError.js'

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
    repeat: shield(shield.type.string, shield.type.number, async (text, times) => text.repeat(times)),
    count: shield({ a: shield.type.number }, async (counter) => counter),
    named: shield({ constructor: shield.type.string }, async (named) => named.constructor),
  }

  it('validates arguments with shield(), and refuses them without', async () => {
    expect(await (await call({ name: 'repeat', args: ['ab', 2] }, telefunctions)).getBody()).toContain('abab')
    expect(await (await call({ name: 'named', args: [{ constructor: 'x' }] }, telefunctions)).getBody()).toContain(
      '"x"',
    )
    // Undeclared fields are dropped
    const response = await call({ name: 'count', args: [{ a: 1, constructor: 'x' }] }, telefunctions)
    expect(response.statusCode).toBe(200)
    expect(await response.getBody()).toBe('{"ret":{"a":1}}')
    const consoleError = vi.spyOn(console, 'error').mockImplementation(() => {})
    onTestFinished(() => consoleError.mockRestore())
    expect((await call({ name: 'repeat', args: [2, 3] }, telefunctions)).statusCode).toBe(422)
    expect((await call({ name: 'getTime', args: ['x'] }, telefunctions)).statusCode).toBe(422)
  })

  it('serves the telefunction that shield() returns for a sync handler, and refuses a sync telefunction', async () => {
    const consoleError = vi.spyOn(console, 'error').mockImplementation(() => {})
    onTestFinished(() => consoleError.mockRestore())
    const trim = shield([shield.type.string], (text) => text.trim())
    expect(await trim(' ok ')).toBe('ok')
    const res = await call({ name: 'trim', args: [' ok '] }, { trim })
    expect([res.statusCode, await res.getBody()]).toEqual([200, '{"ret":"ok"}'])
    expect((await call({ name: 'trim', args: [1] }, { trim })).statusCode).toBe(422)
    const count = (() => 1) as unknown as () => Promise<number>
    const refused = await call({ name: 'count', args: [] }, { count })
    expect(refused.statusCode).toBe(500)
    expect(refused.err).toMatchObject({
      message: expect.stringContaining('count() (`telefunctions`) did not return a promise'),
    })
  })

  it('answers the awaited value of a callable thenable that a sync shield() handler returns, as a direct call does', async () => {
    const resolve = shield([shield.type.string], (text) =>
      Object.assign(() => {}, { then: (onFulfilled: (value: string) => void) => onFulfilled(`resolved ${text}`) }),
    )
    expect(await resolve('hi')).toBe('resolved hi')
    const res = await call({ name: 'resolve', args: ['hi'] }, { resolve })
    expect([res.statusCode, await res.getBody()]).toEqual([200, '{"ret":"resolved hi"}'])
  })

  it('validates the arguments once, and calls the telefunction with what the schemas parsed', async () => {
    const validate = vi.fn(trimmed['~standard'].validate)
    const addTodo = shield({ title: schema<string>(validate), priority }, async (todo) => todo)
    const res = await call({ name: 'addTodo', args: [{ title: '  hi  ', admin: true }] }, { addTodo })
    expect(await res.getBody()).toContain('{"title":"hi","priority":"low"}')
    expect(validate).toHaveBeenCalledTimes(1)
    const refused = await call({ name: 'addTodo', args: [{ title: 5 }] }, { addTodo })
    expect([refused.statusCode, await refused.getBody()]).toEqual([422, 'Shield Validation Error'])
  })

  it('answers 500 to a validator that throws, and lets validators read getContext()', async () => {
    const consoleError = vi.spyOn(console, 'error').mockImplementation(() => {})
    const throwing = shield(
      schema<string>(() => {
        throw new Error('Validator bug')
      }),
      async () => 'unreachable',
    )
    const failed = await call({ name: 'throwing', args: ['a'] }, { throwing })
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
      body: stringify({ name: 'greet', args: ['Alice'] }),
      telefunctions: { greet },
      context: { greeting: 'welcome' },
    })
    expect(await res.getBody()).toContain('Alice, welcome')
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
})

describe('createClient()', () => {
  const telefunctions = {
    greet: shield(shield.type.string, async (name) => `Hello ${name}`),
  }
  const server = new Telefunc({ telefunctions })
  // A custom fetch that hands each request to `server`, and records what it was given.
  const fetchFrom = (inputs: string[], requests: Request[]) => async (input: RequestInfo | URL, init?: RequestInit) => {
    inputs.push(String(input))
    const request = new Request(new URL(String(input), 'http://localhost'), init)
    requests.push(request)
    return (await server.serve({ request }))!
  }

  it('passes a relative URL to a custom fetch as is, and needs one off the page', async () => {
    const inputs: string[] = []
    const client = createClient<typeof telefunctions>({ fetch: fetchFrom(inputs, []) })
    expect(await Promise.resolve(client)).toBe(client)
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

  it("sets its request's parameters in the URL's query, and keeps the rest of the URL", () => {
    const session = new Session({ url: '/_telefunc?_telefunc=txt&token=a=b&foo=1#top', perCall: true })
    expect(session.requestUrl('bin')).toBe(`/_telefunc?token=a=b&foo=1&_telefunc=bin&session=${session.token}#top`)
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
    type Unshielded = { search: (query: string) => AsyncGenerator<number, void, unknown> }
    expectTypeOf(client.search).toEqualTypeOf<ReturnType<typeof createClient<Unshielded>>['search']>()
  })
})

describe('new Telefunc({ telefunctions, client })', () => {
  // Cloudflare's options need no type argument.
  const _cloudflareOptions: CloudflareOptions = {}

  it("runs the client's calls in this process, in the caller's context, and returns their values", async () => {
    const fetch = vi.spyOn(globalThis, 'fetch')
    onTestFinished(() => fetch.mockRestore())
    const bytes = new ReadableStream()
    let ended = false
    const telefunctions = {
      user: async () => getContext<{ user: string }>().user,
      plain: async () => ({ ok: true }),
      frozen: async () => Object.freeze({ ok: true }),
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
    await close(await client.plain())
    expect(await client.frozen()).toEqual({ ok: true })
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

  it("validates a generator's arguments when called, as over HTTP", async () => {
    let validations = 0
    const number: StandardSchemaV1<number> = {
      '~standard': {
        version: 1,
        vendor: 'test',
        validate(value) {
          validations++
          return typeof value === 'number' ? { value } : { issues: [{ message: 'Expected a number' }] }
        },
      },
    }
    const telefunctions = {
      count: shield(number, async function* (n) {
        for (let i = 0; i < n; i++) yield i
      }),
      // What TypeScript compiles `async function*` to for ES2017: a function that returns an async generator
      countCompiled: shield(number, (n) =>
        (async function* () {
          for (let i = 0; i < n; i++) yield i
        })(),
      ),
    }
    const server = new Telefunc({ telefunctions })
    const http = createClient<typeof telefunctions>({
      fetch: async (input, init) =>
        (await server.serve({ request: new Request(new URL(String(input), 'http://localhost'), init) }))!,
    })
    const bound = createClient<typeof telefunctions>()
    new Telefunc({ telefunctions, client: bound })
    const consoleError = vi.spyOn(console, 'error').mockImplementation(() => {})
    onTestFinished(() => consoleError.mockRestore())
    for (const client of [http, bound]) {
      for (const count of [client.count, client.countCompiled]) {
        validations = 0
        const ticks = await count(2)
        expect(validations).toBe(1)
        expect(await ticks.next()).toEqual({ value: 0, done: false })
        expect(await ticks.return(undefined)).toEqual({ value: undefined, done: true })
        await expect(count('x' as never)).rejects.toThrow(ShieldValidationError)
      }
    }
  })

  it('returns what a shielded call returns, a pending one in an object too, as over HTTP', async () => {
    // Like `z.string().transform(async (s) => s.length)`
    const length: StandardSchemaV1<string, number> = {
      '~standard': {
        version: 1,
        vendor: 'test',
        validate: async (value) =>
          typeof value === 'string' ? { value: value.length } : { issues: [{ message: 'Expected a string' }] },
      },
    }
    const scalar = shield(length, async (n) => n)
    const generator = shield(length, async function* (n) {
      yield n
    })
    // What TypeScript compiles `async function*` to for ES2017: a function that returns an async generator
    const factory = shield(length, (n) =>
      (async function* () {
        yield n
      })(),
    )
    // Like `length`, with its validation held till `release()`
    let release = () => {}
    const held: StandardSchemaV1<string, number> = {
      '~standard': {
        version: 1,
        vendor: 'test',
        validate: (value) => new Promise((resolve) => (release = () => resolve({ value: String(value).length }))),
      },
    }
    const heldGenerator = shield(held, async function* (n) {
      yield n
    })
    const upstreamTelefunctions = {
      async *ticks() {
        yield 42
      },
      num: async () => 9,
    }
    const upstream = createClient<typeof upstreamTelefunctions>()
    new Telefunc({ telefunctions: upstreamTelefunctions, client: upstream })
    const telefunctions = {
      pass: () => scalar('word'),
      batch: async () => ({ later: scalar('word') }),
      batchGenerator: async () => ({ later: generator('word') }),
      batchFactory: async () => ({ later: factory('word') }),
      forwarded: async () => ({ ticks: upstream.ticks(), num: upstream.num() }),
      batchHeld: async () => ({ later: heldGenerator('word'), ready: Promise.resolve(22) }),
    }
    const server = new Telefunc({ telefunctions })
    const http = createClient<typeof telefunctions>({
      fetch: async (input, init) =>
        (await server.serve({ request: new Request(new URL(String(input), 'http://localhost'), init) }))!,
    })
    const bound = createClient<typeof telefunctions>()
    new Telefunc({ telefunctions, client: bound })
    for (const client of [http, bound]) {
      expect(await client.pass()).toBe(4)
      expect(await (await client.batch()).later).toBe(4)
      const forwarded = await client.forwarded()
      expect(await forwarded.num).toBe(9)
      const laters = [(await client.batchGenerator()).later, (await client.batchFactory()).later, forwarded.ticks]
      const ticks: number[] = []
      for (const later of laters) for await (const tick of later) ticks.push(tick)
      expect(ticks).toEqual([4, 4, 42])
      // A field's return() ends it (and a loop already reading it) before its validation does, and leaves siblings readable
      const held = await client.batchHeld()
      const loop = (async () => {
        const out: number[] = []
        for await (const tick of held.later) out.push(tick)
        return out
      })()
      expect(await held.ready).toBe(22)
      expect(await held.later.return(Promise.resolve('stop' as never))).toEqual({ value: 'stop', done: true })
      expect(await loop).toEqual([])
      expect(await held.later.return(undefined)).toEqual({ value: undefined, done: true })
      release()
      // close(result) on a pending generator finishes its loop cleanly, sibling settles, 0 unhandled rejections
      const unhandled: unknown[] = []
      const onUnhandled = (reason: unknown) => unhandled.push(reason)
      process.on('unhandledRejection', onUnhandled)
      try {
        const heldClose = await client.batchHeld()
        const closeLoop = (async () => {
          const out: number[] = []
          for await (const tick of heldClose.later) out.push(tick)
          return out
        })()
        expect(await heldClose.ready).toBe(22)
        await close(heldClose)
        expect(await closeLoop).toEqual([])
        release()
        await new Promise((resolve) => setImmediate(resolve))
      } finally {
        process.off('unhandledRejection', onUnhandled)
      }
      expect(unhandled).toEqual([])
    }
  })

  it('close(p) on a failing bound generator emits 0 unhandled rejections', async () => {
    const asyncReject: StandardSchemaV1<string, number> = {
      '~standard': {
        version: 1,
        vendor: 'test',
        validate: async () => ({ issues: [{ message: 'bad' }] }),
      },
    }
    const syncReject: StandardSchemaV1<string, number> = {
      '~standard': {
        version: 1,
        vendor: 'test',
        validate: () => ({ issues: [{ message: 'bad' }] }),
      },
    }
    const unhandled: unknown[] = []
    const onUnhandled = (reason: unknown) => unhandled.push(reason)
    process.on('unhandledRejection', onUnhandled)
    onTestFinished(() => void process.off('unhandledRejection', onUnhandled))
    for (const schema of [asyncReject, syncReject]) {
      const gen = shield(schema, async function* (n) {
        yield n
      })
      const telefunctions = { gen }
      const client = createClient<typeof telefunctions>()
      new Telefunc({ telefunctions, client })
      const p = client.gen('x')
      const next = p.next()
      await close(p)
      await expect(next).rejects.toThrow(ShieldValidationError)
      await new Promise((resolve) => setImmediate(resolve))
    }
    expect(unhandled).toEqual([])
  })

  it('aborts a call by its signal', async () => {
    const telefunctions = { slow: () => new Promise<string>(() => {}) }
    const client = createClient<typeof telefunctions>()
    new Telefunc({ telefunctions, client })
    const controller = new AbortController()
    const slow = withContext(client.slow, { signal: controller.signal })()
    controller.abort()
    await expect(slow).rejects.toMatchObject({ isAbort: true })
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

  it("settles a returned promise, or rejects it on close(), abort() and the call's signal, unread too", async () => {
    const telefunctions = {
      dashboard: async () => ({ summary: Promise.resolve('sum'), report: new Promise<string>(() => {}) }),
    }
    const client = createClient<typeof telefunctions>()
    new Telefunc({ telefunctions, client })
    const controller = new AbortController()
    const signalled = await withContext(client.dashboard, { signal: controller.signal })()
    expect(await signalled.summary).toBe('sum')
    controller.abort()
    await expect(signalled.report).rejects.toThrow('Aborted telefunction call dashboard()')
    const closed = await client.dashboard()
    await close(closed)
    await expect(closed.report).rejects.toThrow('Stream ended before promise resolved')
    const aborted = await client.dashboard()
    abort(aborted)
    await expect(aborted.report).rejects.toThrow('Aborted telefunction call dashboard()')
    // Its `report` is never read: the rejection mustn't be unhandled.
    abort(await client.dashboard())
  })

  it('returns a value it returned twice as one, and a plain object with any keys', async () => {
    const numbers = () =>
      new ReadableStream<number>({
        start(controller) {
          controller.enqueue(1)
          controller.close()
        },
      })
    const telefunctions = {
      sameStream: async () => {
        const stream = numbers()
        return { a: stream, b: stream }
      },
      sameBox: async () => {
        const box = { numbers: numbers() }
        return [box, box]
      },
      constructorKey: async () => ({ constructor: null, ok: true }),
    }
    const client = createClient<typeof telefunctions>()
    new Telefunc({ telefunctions, client })
    const sameStream = await client.sameStream()
    expect(sameStream.b).toBe(sameStream.a)
    expect(await sameStream.a.getReader().read()).toEqual({ done: false, value: 1 })
    const [box, sameBox] = await client.sameBox()
    expect(sameBox).toBe(box)
    expect(await box!.numbers.getReader().read()).toEqual({ done: false, value: 1 })
    expect(await client.constructorKey()).toMatchObject({ constructor: null, ok: true })
  })
})
