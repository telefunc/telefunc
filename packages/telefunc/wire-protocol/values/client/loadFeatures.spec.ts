import { afterEach, assert, beforeEach, expect, test, vi } from 'vitest'
import { concat, encodeIndexedFrame, encodeU32, textEncoder } from '../../wire/envelope.js'
import { uint8ArrayToBase64url } from '../../wire/base64url.js'
import { PUMP_TAG } from '../sendChunks.js'
import { CHANNEL_CLOSE_TIMEOUT_MS, MAX_CHANNELS_PER_CONNECTION } from '../../constants.js'
import type { ClientReplacerContext } from '../types.js'
import type { SseTransport } from '../../channel/client/SseTransport.js'
import { createDeferred, type Deferred } from '../../../utils/createDeferred.js'

type SseTransportModule = typeof import('../../channel/client/SseTransport.js')

// A page's first call that carries a value loads that value's code: each chunk's load is held here till a test lets it
// finish, or fails, as the chunk's request would.
const FEATURES = ['streams', 'channels', 'broadcasts'] as const
type Feature = (typeof FEATURES)[number]
const chunkLoadError = new Error('The client chunk failed to load')

let gates: Record<Feature, Deferred<void>>
let failing: Set<Feature>
let imported: Feature[]
/** The chunk loads a test started, each settled before the next test's fresh modules. */
let loads: Promise<unknown>[]
let posts: string[]
let respond: () => Response
let pageWires: SseTransport[]
type PageHideListener = (event: { persisted: boolean }) => void
let pageHideListeners: Set<PageHideListener>

beforeEach(() => {
  Reflect.deleteProperty(globalThis, '_telefunc')
  vi.resetModules()
  failing = new Set()
  imported = []
  loads = []
  posts = []
  gates = {
    streams: createDeferred(),
    channels: createDeferred(),
    broadcasts: createDeferred(),
  }
  // A page's `window` is its global object: a `pagehide` listener may be added on either.
  const listeners = new Set<PageHideListener>()
  pageHideListeners = listeners
  const addEventListener = (type: string, listener: PageHideListener) => {
    if (type === 'pagehide') listeners.add(listener)
  }
  const removeEventListener = (type: string, listener: PageHideListener) => {
    if (type === 'pagehide') listeners.delete(listener)
  }
  vi.stubGlobal('addEventListener', addEventListener)
  vi.stubGlobal('removeEventListener', removeEventListener)
  // The client runs in a browser only.
  const location = { href: 'http://localhost/' }
  vi.stubGlobal('location', location)
  vi.stubGlobal('window', {
    scrollY: 0,
    location,
    // The page's global object.
    get fetch() {
      return globalThis.fetch
    },
    addEventListener,
    removeEventListener,
  })
  const wires: SseTransport[] = []
  pageWires = wires
  vi.doMock('../../channel/client/SseTransport.js', async (importOriginal: () => Promise<SseTransportModule>) => {
    const original = await importOriginal()
    class PageSseTransport extends original.SseTransport {
      constructor(options: ConstructorParameters<typeof original.SseTransport>[0]) {
        super(options)
        wires.push(this)
      }
    }
    return { ...original, SseTransport: PageSseTransport }
  })
  for (const feature of FEATURES) {
    vi.doMock(`./${feature}.js`, (importOriginal: () => Promise<unknown>) => {
      imported.push(feature)
      const load = (async () => {
        await gates[feature].promise
        if (failing.delete(feature)) throw chunkLoadError
        return importOriginal()
      })()
      loads.push(load)
      return load
    })
  }
})
afterEach(async () => {
  // A load a test left held finishes before the next test's fresh modules.
  for (const feature of FEATURES) gates[feature].resolve()
  await Promise.allSettled(loads)
  // The fake page's wires may still be waiting to connect when the call settles.
  for (const wire of pageWires) wire.dispose()
  vi.doUnmock('../../channel/client/SseTransport.js')
  for (const feature of FEATURES) vi.doUnmock(`./${feature}.js`)
  vi.unstubAllGlobals()
})

async function page(useConfiguredFetch = true) {
  const { config } = await import('../../../client/clientConfig.js')
  if (useConfiguredFetch) {
    config.fetch = async (_url, init) => {
      const body = init?.body
      if (typeof body === 'string' && body.includes('"file"')) {
        posts.push(body)
        return respond()
      }
      // A channel's own requests: there is no server.
      return new Promise<Response>(() => {})
    }
  }
  const { remoteTelefunctionCall } = await import('../../../client/remoteTelefunctionCall.js')
  const { withContext } = await import('../../../client/withContext.js')
  const { ConnectionError } = await import('../../../client/ConnectionError.js')
  const call = (args: unknown[]) => remoteTelefunctionCall('/p.telefunc.ts', 'onP', args)
  return { config, call, withContext, ConnectionError }
}

const isAbort = (err: unknown) => typeof err === 'object' && err !== null && 'isAbort' in err && err.isAbort === true
const settledWithin = (promise: Promise<unknown>, ms: number) =>
  Promise.race([
    promise.then(
      (value) => value,
      (err: unknown) => err,
    ),
    new Promise((resolve) => setTimeout(() => resolve('pending'), ms)),
  ])

const tag = (prefix: string, metadata: object) => prefix + JSON.stringify(metadata)
const CHANNEL = tag('!TelefuncChannel:', { channelId: 'c1' })
const GENERATOR = tag('!TelefuncGenerator:', { __index: 0 })

/** A text response, its values as the server writes them. */
const text = (ret: unknown) => () => new Response(JSON.stringify({ ret }))

/** A streamed response whose stream 0 sends `42` and stays open by default. */
function streamed(
  ret: Record<string, string>,
  { sse = false, frames = [encodeIndexedFrame(0, PUMP_TAG.DATA, textEncoder.encode('42'))], onCancel = () => {} } = {},
) {
  return () => {
    const metadata = textEncoder.encode(JSON.stringify({ ret }))
    let sent = false
    const body = new ReadableStream<Uint8Array>({
      pull(controller) {
        if (sent) return
        sent = true
        const bytes = concat(encodeU32(metadata.length), metadata, ...frames)
        controller.enqueue(sse ? textEncoder.encode(`data: ${uint8ArrayToBase64url(bytes)}\n\n`) : bytes)
      },
      cancel() {
        onCancel()
      },
    })
    return new Response(body, { headers: { 'content-type': sse ? 'text/event-stream' : 'application/octet-stream' } })
  }
}

/** A call that loads the streams chunk. */
async function warmStreams(call: (args: unknown[]) => Promise<unknown>) {
  gates.streams.resolve()
  respond = streamed({ gen: GENERATOR })
  await call([])
}

test.each([0, null])('a response body that errors with %s fails both returned streams with it', async (reason) => {
  const { call } = await page()
  gates.streams.resolve()
  const ret = [0, 1].map((index) => tag('!TelefuncStream:', { __index: index }))
  const metadata = textEncoder.encode(JSON.stringify({ ret }))
  const reading = createDeferred<ReadableStreamDefaultController<Uint8Array>>()
  const body = new ReadableStream<Uint8Array>(
    {
      start(controller) {
        const frames = [0, 1, 1].map((index) => encodeIndexedFrame(index, PUMP_TAG.DATA, textEncoder.encode('42')))
        controller.enqueue(concat(encodeU32(metadata.length), metadata, ...frames))
      },
      pull(controller) {
        reading.resolve(controller)
      },
    },
    { highWaterMark: 0 },
  )
  respond = () => new Response(body, { headers: { 'content-type': 'application/octet-stream' } })
  const [first, second] = (await call([])) as [ReadableStream<Uint8Array>, ReadableStream<Uint8Array>]
  const a = first.getReader()
  const b = second.getReader()
  await a.read()
  await b.read()
  const rejected = expect(a.read()).rejects.toBe(reason)
  const controller = await reading.promise
  controller.error(reason)
  await rejected
  await expect(b.read()).rejects.toBe(reason)
  expect(body.locked).toBe(false)
})

test('two calls share a failing chunk load, then the next call retries it', async () => {
  const { call, withContext, ConnectionError } = await page()
  const { onAbort } = await import('../../../client/remoteTelefunctionCall/onAbort.js')
  let told = 0
  onAbort(() => told++)
  const aborted: boolean[] = []
  // Each microtask from the chunk's failure to the second call's rejection.
  for (let ticks = 0; ticks <= 16; ticks++) {
    told = 0
    const bodies: { cancelCount: number }[] = []
    respond = () => {
      const body = { cancelCount: 0 }
      bodies.push(body)
      return streamed({ gen: GENERATOR }, { onCancel: () => body.cancelCount++ })()
    }
    gates.streams = createDeferred()
    failing.add('streams')
    const controller = new AbortController()
    const first = settledWithin(call([]), 1000)
    const second = settledWithin(withContext(call, { signal: controller.signal })([]), 1000)
    // Both calls wait for the same chunk load.
    await vi.waitFor(() => expect(posts).toHaveLength(2 * (ticks + 1)))
    await new Promise((resolve) => setTimeout(resolve, 20))
    gates.streams.resolve()
    void abortAfterTicks(controller, ticks)
    expect(await first).toBeInstanceOf(ConnectionError)
    const settled = await second
    const message = `aborted after ${ticks} microtasks: ${String(settled)}`
    expect(isAbort(settled) || settled instanceof ConnectionError, message).toBe(true)
    expect(told, message).toBe(isAbort(settled) ? 1 : 0)
    const cancelCounts = bodies.map((body) => body.cancelCount)
    expect(cancelCounts, message).toEqual([1, 1])
    expect(imported).toHaveLength(ticks + 1)
    aborted.push(isAbort(settled))
  }
  // The abort lands both before the failure and after it.
  expect(aborted.at(0)).toBe(true)
  expect(aborted.at(-1)).toBe(false)

  gates.streams = createDeferred()
  respond = streamed(
    { gen: GENERATOR },
    { frames: [encodeIndexedFrame(0, PUMP_TAG.END, new Uint8Array()), encodeU32(0)] },
  )
  gates.streams.resolve()
  const ret = await call([])
  assertHas(ret, 'gen')
  assert(isAsyncIterable(ret.gen))
  expect(await Array.fromAsync(ret.gen)).toEqual([])
  expect(imported).toHaveLength(18)
})

test.each([false, true])(
  'a load that fails after the streamed body is read cancels the body once and releases its reader (SSE: %s)',
  async (sse) => {
    const { call, ConnectionError } = await page()
    gates.streams.resolve()
    let ownCancels = 0
    const response = streamed({ channel: CHANNEL, gen: GENERATOR }, { sse, onCancel: () => ownCancels++ })()
    respond = () => response
    failing.add('channels')
    gates.channels.resolve()

    await expect(call([])).rejects.toBeInstanceOf(ConnectionError)
    expect(ownCancels).toBe(1)
    assert(response.body)
    expect(response.body.locked).toBe(false)
    const reader = response.body.getReader()
    try {
      expect(await reader.read()).toEqual({ done: true, value: undefined })
    } finally {
      reader.releaseLock()
    }
  },
)

test.each([false, true])(
  'a streamed response releases its reader once its values read all they carried (SSE: %s)',
  async (sse) => {
    const { call } = await page()
    gates.streams.resolve()
    const frames = [
      encodeIndexedFrame(0, PUMP_TAG.DATA, textEncoder.encode('42')),
      encodeIndexedFrame(0, PUMP_TAG.END, new Uint8Array()),
      encodeU32(0),
    ]
    let ownCancels = 0
    const response = streamed({ gen: GENERATOR }, { sse, frames, onCancel: () => ownCancels++ })()
    respond = () => response
    const ret = await call([])
    assertHas(ret, 'gen')
    assert(isAsyncIterable(ret.gen))
    expect(await Array.fromAsync(ret.gen)).toEqual([42])
    assert(response.body)
    expect(response.body.locked).toBe(false)
    expect(ownCancels).toBe(0)
  },
)

test('a cold upload locks on invocation and releases on abort during the load', async () => {
  const { call, withContext } = await page()
  let sourceCancelled = 0
  const upload = new ReadableStream({
    cancel() {
      sourceCancelled++
    },
  })
  const controller = new AbortController()
  const pending = withContext(call, { signal: controller.signal })([upload])
  expect(upload.locked).toBe(true)
  await vi.waitFor(() => expect(imported).toEqual(['channels']))
  controller.abort()
  expect(isAbort(await settledWithin(pending, 200))).toBe(true)
  expect(posts).toEqual([])
  expect(sourceCancelled).toBe(1)
  expect(upload.locked).toBe(false)
})

test("a cold upload whose header getter throws releases the upload to the app's retry", async () => {
  const { config, call } = await page()
  let token: string | null = 'valid'
  config.headers = {
    get Authorization() {
      if (token === null) throw new TypeError('The session is gone')
      return token
    },
  }
  let sourceCancelled = 0
  const upload = new ReadableStream(
    {
      cancel() {
        sourceCancelled++
      },
    },
    { highWaterMark: 0 },
  )
  token = null
  const pending = call([upload])
  token = 'restored'
  await expect(pending).rejects.toThrow()
  expect(posts).toEqual([])
  expect(sourceCancelled).toBe(1)
  expect(upload.locked).toBe(false)
  respond = text(1)
  gates.channels.resolve()
  expect(await call([upload])).toBe(1)
})

test.each(['headers', 'httpHeaders'] as const)(
  "a cold callback call sends the config.%s of its invocation, and the wire its channel opens the app's current one",
  async (option) => {
    const { config, call } = await page()
    const sent: string[] = []
    const fetch = config.fetch
    assert(fetch)
    config.fetch = async (url, init) => {
      const kind = typeof init?.body === 'string' && init.body.includes('"file"') ? 'call' : 'wire'
      sent.push(`${kind}:${new Headers(init?.headers).get('x-workspace')}`)
      return fetch(url, init)
    }
    respond = text(1)
    const headers = { 'x-workspace': 'before' }
    config[option] = headers
    const arg = { value: 'before', callback() {} }
    const pending = call([arg])
    arg.value = 'after'
    headers['x-workspace'] = 'after'
    gates.channels.resolve()
    await pending
    await vi.waitFor(() => expect(sent.length).toBeGreaterThanOrEqual(2))
    expect(new Set(sent)).toEqual(new Set(['call:before', 'wire:after']))
    expect(JSON.parse(posts[0] ?? '').args[0].value).toBe('before')
  },
)

test.each(['headers', 'httpHeaders'] as const)(
  'an open wire sends the config.%s the app updated in place, as a refreshed token',
  async (option) => {
    const { config, call } = await page()
    const sent: string[] = []
    let opened = false
    config.fetch = async (_url, init) => {
      if (typeof init?.body === 'string' && init.body.includes('"file"')) return respond()
      sent.push(`${init?.keepalive ? 'close' : 'wire'}:${new Headers(init?.headers).get('x-workspace')}`)
      if (new Headers(init?.headers).get('Accept') !== 'text/event-stream') return new Promise<Response>(() => {})
      opened = true
      return new Response(new ReadableStream(), { headers: { 'Content-Type': 'text/event-stream' } })
    }
    respond = text(1)
    const headers = { 'x-workspace': 'before' }
    config[option] = headers
    gates.channels.resolve()
    await call([{ callback() {} }])
    await vi.waitFor(() => expect(opened).toBe(true))
    headers['x-workspace'] = 'after'
    // The page leaves for good.
    for (const listener of pageHideListeners) listener({ persisted: false })
    expect(new Set(sent.filter((request) => request.startsWith('wire:')))).toEqual(new Set(['wire:before']))
    expect(sent.at(-1)).toBe('close:after')
  },
)

test.each(['configured', 'page'] as const)(
  "a cold upload and its wire use the invocation's %s fetch",
  async (source) => {
    const used: string[] = []
    const { config, call } = await page(source === 'configured')
    const setFetch = (name: string) => {
      const fetch = recordingFetch(name, used)
      if (source === 'configured') config.fetch = fetch
      else vi.stubGlobal('fetch', fetch)
    }
    respond = text(1)
    setFetch('before')
    const pending = call([new ReadableStream()])
    setFetch('after')
    gates.channels.resolve()
    await pending
    await vi.waitFor(() => expect(used).toContain('before:wire'))
    expect(used.filter((use) => use.startsWith('after'))).toEqual([])
    expect(used).toContain('before:call')
  },
)

test.each(['config.channel.transports', 'withContext()'] as const)(
  "a cold upload's channel opens on the transports its invocation read from %s, though the app then changes that list in place",
  async (source) => {
    const { config, call, withContext } = await page()
    const used: string[] = []
    config.fetch = recordingFetch('page', used)
    let sockets = 0
    vi.stubGlobal(
      'WebSocket',
      class {
        constructor() {
          sockets++
          throw new Error('No server')
        }
      },
    )
    respond = text(1)
    const transports: ('sse' | 'ws')[] = ['sse']
    let pending: Promise<unknown>
    if (source === 'config.channel.transports') {
      config.channel = { transports }
      pending = call([new ReadableStream()])
    } else {
      pending = withContext(call, { channel: { transports } })([new ReadableStream()])
    }
    transports.splice(0, 1, 'ws')
    gates.channels.resolve()
    await pending
    await vi.waitFor(() => expect(used).toContain('page:wire'))
    expect(sockets).toBe(0)
  },
)

test("a second client module instance's channels open with its own fetch", async () => {
  const first = await page()
  respond = text(1)
  gates.channels.resolve()
  await first.call([{ callback() {} }])
  vi.resetModules()
  const second = await page()
  const used: string[] = []
  second.config.fetch = recordingFetch('second', used)
  const connectionKey = crypto.randomUUID()
  await second.withContext(second.call, { channel: { connectionKey } })([{ callback() {} }])
  await vi.waitFor(() => expect(used).toContain('second:wire'))
  expect(used).toContain('second:call')
})

test.each(['createChannel', 'sendStream'] as const)(
  'an extension whose replacer calls %s() without importing telefunc/__internal/channels throws before sending',
  async (method) => {
    const { call, config } = await page()
    config.extensions.push({
      name: 'ask',
      requestTypes: [
        {
          prefix: '!Ask:',
          detect: (value: unknown): value is 'ask' => value === 'ask',
          replace(_value: 'ask', context: ClientReplacerContext) {
            if (method === 'sendStream')
              return context.sendStream(() => ({ next: async () => ({ done: true, value: undefined }), cancel() {} }))
            context.createChannel({ ack: true })
            return { metadata: {}, close() {}, abort() {} }
          },
        },
      ],
    })
    expect(() => call(['ask'])).toThrow(/telefunc\/__internal\/channels/)
    expect(posts).toEqual([])
    expect(imported).toEqual([])
  },
)

test('serialization failure at invocation cancels the upload an earlier argument claimed', async () => {
  const { call, withContext } = await page()
  const cancel = vi.fn()
  const upload = new ReadableStream({ cancel })
  const second = new ReadableStream()
  const secondReader = second.getReader()
  const controller = new AbortController()

  try {
    expect(() => withContext(call, { signal: controller.signal })([upload, second])).toThrow(/locked/)
    expect(cancel).toHaveBeenCalledOnce()
    expect(upload.locked).toBe(false)
    controller.abort()
    expect(cancel).toHaveBeenCalledOnce()
    expect(posts).toEqual([])
    expect(imported).toEqual([])
  } finally {
    secondReader.releaseLock()
  }
})

test.each([
  ['cold', [1, 1, 1], { done: true, value: undefined }],
  ['warm', [1, 0, 0], { done: false, value: Uint8Array.of(42) }],
] as const)(
  "a %s call whose connection refuses an upload's channel sends nothing and cancels each upload it took",
  async (mode, cancelCounts, refusedRead) => {
    const { call, withContext } = await page()
    respond = text(1)
    gates.channels.resolve()
    if (mode === 'warm') await call([() => {}])
    posts = []
    const cancels = [vi.fn(), vi.fn(), vi.fn()]
    const uploads = cancels.map(
      (cancel) => new ReadableStream({ start: (controller) => controller.enqueue(Uint8Array.of(42)), cancel }),
    )
    // The first upload and the callbacks take every channel the connection has: the second upload's open is refused.
    const callbacks = Array.from({ length: MAX_CHANNELS_PER_CONNECTION - 1 }, () => () => {})
    const send = () =>
      withContext(call, { channel: { connectionKey: 'full' } })([uploads[0], ...callbacks, uploads[1], uploads[2]])
    const refused = /too many channels on one connection/i

    if (mode === 'warm') expect(send).toThrow(refused)
    else await expect(send()).rejects.toThrow(refused)
    expect(posts).toEqual([])
    expect(cancels.map((cancel) => cancel.mock.calls.length)).toEqual(cancelCounts)
    expect(uploads.map((upload) => upload.locked)).toEqual([false, false, false])
    // A warm call takes an upload only once its channel opens: the app can retry the refused one on another connection.
    expect(await uploads[1]?.getReader().read()).toEqual(refusedRead)
  },
)

test(
  'a reply chunk load failure cancels the ongoing request upload',
  { timeout: CHANNEL_CLOSE_TIMEOUT_MS + 5_000 },
  async () => {
    const { call, ConnectionError } = await page()
    const cancel = vi.fn()
    const upload = new ReadableStream({ cancel })
    gates.channels.resolve()
    failing.add('streams')
    gates.streams.resolve()
    respond = streamed({ gen: GENERATOR })

    await expect(call([upload])).rejects.toBeInstanceOf(ConnectionError)
    // The call closes the upload's channel, which never opened: the close stops waiting for the server, which ends the
    // upload.
    await vi.waitFor(() => expect(cancel).toHaveBeenCalledOnce(), { timeout: CHANNEL_CLOSE_TIMEOUT_MS + 1_000 })
    expect(upload.locked).toBe(false)
    expect(posts).toHaveLength(1)
  },
)

test('an extension without the broadcast capability gets a usage error at createBroadcast()', async () => {
  const { call, config } = await page()
  config.extensions.push({
    name: 'broadcast',
    responseTypes: [
      {
        prefix: '!Broadcast:',
        revive(metadata: { key: string }, context) {
          expect(() => context.createBroadcast({ channelId: 'b1', key: metadata.key })).toThrow(
            /telefunc\/__internal\/broadcasts/,
          )
          return { value: metadata, close() {}, abort() {} }
        },
      },
    ],
  })
  respond = text(tag('!Broadcast:', { key: 'updates' }))
  expect(await call([])).toHaveProperty('key', 'updates')
  expect(imported).toEqual([])
})

test('an extension response whose values are their metadata loads no code', async () => {
  const { call, config } = await page()
  config.extensions.push({
    name: 'count',
    responseTypes: [
      {
        prefix: '!Count:',
        revive: (metadata: { count: number }) => ({ value: { count: metadata.count }, close() {}, abort() {} }),
      },
    ],
  })
  respond = text(tag('!Count:', { count: 7 }))
  expect(await call([])).toHaveProperty('count', 7)
  expect(imported).toEqual([])
})

test('a second client module instance gets a native File from the shared feature cache', async () => {
  const first = await page()
  await warmStreams(first.call)
  vi.resetModules()
  const second = await page()
  respond = streamed(
    {
      file: tag('!TelefuncFile:', { __index: 0, size: 3, name: 'cat.txt', type: 'text/plain', lastModified: 12 }),
    },
    {
      frames: [
        encodeIndexedFrame(0, PUMP_TAG.DATA, textEncoder.encode('cat')),
        encodeIndexedFrame(0, PUMP_TAG.END, new Uint8Array()),
      ],
    },
  )

  const ret = await second.call([])
  assertHas(ret, 'file')
  assert(ret.file instanceof File)
  expect(ret.file.name).toBe('cat.txt')
  expect(ret.file.lastModified).toBe(12)
  expect(await ret.file.text()).toBe('cat')
})

test('a native response parses the text from a pre-import Response.prototype.text interceptor', async () => {
  const readText = Response.prototype.text
  const interceptor = vi.spyOn(Response.prototype, 'text').mockImplementation(async function (this: Response) {
    return (await readText.call(this)).replace('original', 'intercepted')
  })
  try {
    const { call } = await page()
    respond = text('original')
    expect(await call([])).toBe('intercepted')
    expect(interceptor).toHaveBeenCalledOnce()
  } finally {
    interceptor.mockRestore()
  }
})

test.each([
  'before its text() starts',
  'while its text() reads',
  'while its text() reads, which then resolves',
  'while its text() reads, which then rejects',
] as const)(
  'a call aborted %s, on a response without a body stream, rejects at once, telling onAbort() once',
  async (when) => {
    const { call, withContext } = await page()
    const { onAbort } = await import('../../../client/remoteTelefunctionCall/onAbort.js')
    const told: unknown[] = []
    onAbort((err) => told.push(err))
    const response = new Response() // A null body, as fetch polyfills return.
    const body = createDeferred<string>()
    response.text = vi.fn(() => body.promise)
    const controller = new AbortController()
    respond = () => {
      if (when === 'before its text() starts') controller.abort()
      return response
    }
    const pending = withContext(call, { signal: controller.signal })([])
    if (when !== 'before its text() starts') {
      await vi.waitFor(() => expect(response.text).toHaveBeenCalledOnce())
      controller.abort()
    }
    const rejected = await settledWithin(pending, 200)
    expect(isAbort(rejected)).toBe(true)
    expect(response.text).toHaveBeenCalledTimes(when === 'before its text() starts' ? 0 : 1)
    if (when === 'while its text() reads, which then resolves') body.resolve(JSON.stringify({ ret: 1 }))
    if (when === 'while its text() reads, which then rejects') body.reject(new TypeError('Failed to fetch'))
    await new Promise((resolve) => setImmediate(resolve))
    expect(told).toHaveLength(1)
    expect(told[0]).toBe(rejected)
  },
)

test('a call aborted as its streamed metadata arrives rejects as aborted, telling onAbort() once', async () => {
  const { call, withContext } = await page()
  const { onAbort } = await import('../../../client/remoteTelefunctionCall/onAbort.js')
  const told: unknown[] = []
  onAbort((err) => told.push(err))
  gates.streams.resolve()
  const controller = new AbortController()
  const metadata = textEncoder.encode(JSON.stringify({ ret: 1 }))
  const body = new ReadableStream<Uint8Array>(
    {
      // As a fetch adapter's progress handler may: the abort runs in the turn the bytes arrive.
      pull(source) {
        source.enqueue(concat(encodeU32(metadata.length), metadata))
        controller.abort()
      },
    },
    { highWaterMark: 0 },
  )
  respond = () => new Response(body, { headers: { 'content-type': 'application/octet-stream' } })
  let rejected: unknown
  try {
    await withContext(call, { signal: controller.signal })([])
  } catch (err) {
    rejected = err
  }
  expect(isAbort(rejected)).toBe(true)
  expect(told).toEqual([rejected])
  expect(body.locked).toBe(false)
})

/** An app's `config.fetch` that records, in `used`, each request it makes as `<name>:call` or `<name>:wire`. */
function recordingFetch(name: string, used: string[]): typeof fetch {
  return async (_url, init) => {
    const body = init?.body
    if (typeof body === 'string' && body.includes('"file"')) {
      used.push(`${name}:call`)
      posts.push(body)
      return respond()
    }
    used.push(`${name}:wire`)
    return new Promise<Response>(() => {})
  }
}

async function abortAfterTicks(controller: AbortController, ticks: number) {
  for (let tick = 0; tick < ticks; tick++) await null
  controller.abort()
}

function isAsyncIterable(value: unknown): value is AsyncIterable<unknown> {
  return typeof value === 'object' && value !== null && Symbol.asyncIterator in value
}

function assertHas<K extends string>(value: unknown, key: K): asserts value is Record<K, unknown> {
  expect(value).toHaveProperty(key)
}
