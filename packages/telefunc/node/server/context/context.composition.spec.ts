import { expect, it, vi } from 'vitest'
import { Hono } from 'hono'
import { Telefunc } from '../../../serve/node.js'
import { createClient } from '../../../client/createClient.js'
import { getContext, provideTelefuncContext } from './getContext.js'
import { Broadcast, BroadcastChannel } from '../../../wire-protocol/channel/server/ServerBroadcast.js'
import { configureBroadcastTransport, disposeBackend } from '../../../wire-protocol/backend/install.js'
import type { BroadcastTransport } from '../../../wire-protocol/backend/TransportBroadcastDriver.js'
import type { Unsubscribe } from '../../../wire-protocol/channel/channel.js'
import { onBug } from '../runTelefunc/onBug.js'

// After an e2e build, `node_modules` points to that app's server entry, whose `.telefunc.js` files would replace these.
vi.mock('@brillout/vite-plugin-server-entry/runtime', () => ({ importServerProductionEntry: async () => false }))

type AppContext = { user: string }

const tick = () => new Promise((resolve) => setTimeout(resolve, Math.random() * 5))

function userOrNone() {
  try {
    return getContext<AppContext>().user
  } catch {
    return 'none'
  }
}

// An app whose middleware provides the user once, before `serve()` and before its pages call the bound `api`.
function createApp() {
  const telefunctions = {
    async whoami() {
      await tick()
      const { user } = getContext<AppContext>()
      return { user }
    },
  }
  const api = createClient<typeof telefunctions>()
  const telefunc = new Telefunc({ telefunctions, client: api })
  const app = new Hono()
  app.use('*', async (c, next) => {
    await tick()
    const user = c.req.header('x-user')
    if (!user) return next()
    return provideTelefuncContext({ user }, next)
  })
  app.all('/_telefunc', async (c) => {
    const response = await telefunc.serve({ request: c.req.raw })
    return response ?? c.notFound()
  })
  app.get('/ssr', async (c) => {
    await tick()
    return c.json(await api.whoami())
  })
  // The browser's client, calling over HTTP.
  const http = (user?: string) =>
    createClient<typeof telefunctions>({
      url: 'http://localhost/_telefunc',
      headers: user ? { 'x-user': user } : {},
      fetch: async (input, init) => app.fetch(new Request(input, init)),
    })
  const ssr = async (user: string): ReturnType<typeof telefunctions.whoami> =>
    (await app.request('/ssr', { headers: { 'x-user': user } })).json()
  return { http, ssr }
}

it('keeps concurrent requests apart', async () => {
  const { http, ssr } = createApp()
  const users = ['alice', 'bob', 'carol']
  const calls = [1, 2, 3].flatMap(() =>
    users.flatMap((user) => [
      { user, result: http(user).whoami() },
      { user, result: ssr(user) },
    ]),
  )
  const answered = await Promise.all(calls.map(async ({ result }) => (await result).user))
  expect(answered).toEqual(calls.map(({ user }) => user))
})

it('runs Broadcast callbacks and channel close callbacks without the context of the request that publishes or closes, which keeps its own', async () => {
  const heard: Record<string, string[]> = {}
  const hear = (name: string) => () => {
    heard[name] ??= []
    heard[name].push(userOrNone())
  }
  Broadcast.subscribe('news', hear('outside'))
  let channel: BroadcastChannel | undefined
  const telefunctions = {
    async subscribe() {
      Broadcast.subscribe('news', hear('subscribe'))
      Broadcast.subscribeBinary('news', hear('subscribeBinary'))
      channel = new BroadcastChannel({ key: 'news' })
      channel.subscribe(hear('channel'))
      channel.subscribeBinary(hear('channelBinary'))
      channel.onClose(hear('onClose'))
    },
    async publish() {
      const mine = new BroadcastChannel({ key: 'news' })
      // Before the first `await`
      Broadcast.publish('news', 'hello')
      Broadcast.publishBinary('news', new Uint8Array([1]))
      void mine.publish('hello')
      void mine.publishBinary(new Uint8Array([1]))
      const beforeAwait = userOrNone()
      await tick()
      await Broadcast.publish('news', 'hello')
      const afterPublish = userOrNone()
      await Broadcast.publishBinary('news', new Uint8Array([1]))
      const afterPublishBinary = userOrNone()
      await mine.publish('hello')
      const afterChannelPublish = userOrNone()
      await mine.publishBinary(new Uint8Array([1]))
      const afterChannelPublishBinary = userOrNone()
      await channel?.close()
      const afterClose = userOrNone()
      return {
        beforeAwait,
        afterPublish,
        afterPublishBinary,
        afterChannelPublish,
        afterChannelPublishBinary,
        afterClose,
      }
    },
  }
  const telefunc = new Telefunc({ telefunctions })
  const app = new Hono()
  app.all(
    '/_telefunc',
    async (c) =>
      (await telefunc.serve({ request: c.req.raw, context: { user: c.req.header('x-user') } })) ?? c.notFound(),
  )
  const http = (user: string) =>
    createClient<typeof telefunctions>({
      url: 'http://localhost/_telefunc',
      headers: { 'x-user': user },
      fetch: async (input, init) => app.fetch(new Request(input, init)),
    })
  await http('bob').subscribe()
  expect(await http('alice').publish()).toMatchObject({
    beforeAwait: 'alice',
    afterPublish: 'alice',
    afterPublishBinary: 'alice',
    afterChannelPublish: 'alice',
    afterChannelPublishBinary: 'alice',
    afterClose: 'alice',
  })
  const fourTimes = ['none', 'none', 'none', 'none']
  await vi.waitFor(() =>
    expect(heard).toEqual({
      outside: fourTimes,
      subscribe: fourTimes,
      subscribeBinary: fourTimes,
      channel: fourTimes,
      channelBinary: fourTimes,
      onClose: ['none'],
    }),
  )
})

it('runs `signal` listeners without the context of the request that aborts them', async () => {
  const heard: string[] = []
  let releaseListen: (() => void) | undefined
  const listenController = new AbortController()
  const telefunctions = {
    async listen() {
      getContext<AppContext>().signal.addEventListener('abort', () => heard.push(userOrNone()))
      await new Promise<void>((resolve) => (releaseListen = resolve))
    },
    async abortListen() {
      listenController.abort()
      return userOrNone()
    },
  }
  const telefunc = new Telefunc({ telefunctions })
  const request = (name: string, signal?: AbortSignal) =>
    new Request('http://localhost/_telefunc', {
      method: 'POST',
      headers: { 'content-type': 'text/plain', 'x-telefunc-request': 'txt' },
      body: JSON.stringify({ name, args: [] }),
      signal,
    })
  const listen = telefunc.serve({ request: request('listen', listenController.signal), context: { user: 'bob' } })
  await vi.waitFor(() => expect(releaseListen).toBeDefined())
  const response = await telefunc.serve({ request: request('abortListen'), context: { user: 'alice' } })
  expect(await response?.text()).toContain('alice')
  releaseListen!()
  await listen
  expect(heard).toEqual(['none'])
})

it("runs Broadcast callbacks without the context of the request that opened the broadcast transport's connection", async () => {
  // A broker connection whose messages arrive, as a socket's do, in the context of the code that opened it.
  const createBroker = () => {
    const listeners = new Map<string, (payload: never, info: { seq: number; timestamp: number }) => void>()
    const inbox: (() => void)[] = []
    let wake: (() => void) | undefined
    let seq = 0
    const connect = async () => {
      for (;;) {
        for (const deliver of inbox.splice(0)) {
          deliver()
        }
        await new Promise<void>((resolve) => (wake = resolve))
      }
    }
    const send = (key: string, payload: unknown) => {
      const info = { seq: ++seq, timestamp: Date.now() }
      inbox.push(() => listeners.get(key)?.(payload as never, info))
      wake?.()
      return info
    }
    const listen = (key: string, onMessage: (payload: never, info: { seq: number; timestamp: number }) => void) => {
      // As ioredis' `lazyConnect`: the first subscriber connects.
      if (!wake) void connect()
      listeners.set(key, onMessage)
      return () => listeners.delete(key)
    }
    const transport: BroadcastTransport = {
      send,
      sendBinary: (key, payload) => send(`binary:${key}`, payload),
      listen,
      listenBinary: (key, onMessage) => listen(`binary:${key}`, onMessage),
    }
    return { transport, connect }
  }
  try {
    for (const connectedBy of ['bob', 'dave']) {
      const broker = createBroker()
      configureBroadcastTransport(broker.transport)
      // As an app whose module creating the Redis client first loads in Dave's request, under a middleware.
      if (connectedBy === 'dave') provideTelefuncContext({ user: 'dave' }, () => void broker.connect())
      const heard: Record<string, string[]> = {}
      const hear = (name: string) => () => {
        heard[name] ??= []
        heard[name].push(userOrNone())
      }
      provideTelefuncContext({ user: 'bob' }, () => {
        Broadcast.subscribe('news', hear('subscribe'))
        Broadcast.subscribeBinary('news', hear('subscribeBinary'))
      })
      const publisher = await provideTelefuncContext({ user: 'alice' }, async () => {
        await Broadcast.publish('news', 'hello')
        await Broadcast.publishBinary('news', new Uint8Array([1]))
        return userOrNone()
      })
      expect(publisher).toBe('alice')
      await vi.waitFor(() => expect(heard).toEqual({ subscribe: ['none'], subscribeBinary: ['none'] }))
    }
  } finally {
    disposeBackend()
  }
})

// A subscriber removed while a transport replaces the broker and before it moved, by another one's callback or by the
// old broker's stop.
for (const removedBy of ['a callback on the new broker', "the old broker's stop"]) {
  it(`a Broadcast subscriber removed by ${removedBy} while a transport replaces the broker stays removed`, async () => {
    type Listener = (payload: never, info: { seq: number; timestamp: number }) => void
    const events: string[] = []
    const heard: string[] = []
    const removed = new AbortController()
    const createBroker = (name: string) => {
      const listeners = new Map<string, Listener>()
      let seq = 0
      const send = (key: string, payload: unknown) => {
        const info = { seq: ++seq, timestamp: Date.now() }
        listeners.get(key)?.(payload as never, info)
        return info
      }
      const listen = (key: string, onMessage: Listener) => {
        events.push(`start ${name} ${key}`)
        // The new broker tells the keys it listens on already that another joined.
        if (name === 'next') for (const other of [...listeners.keys()]) send(other, JSON.stringify('joined'))
        listeners.set(key, onMessage)
        return () => {
          events.push(`stop ${name} ${key}`)
          listeners.delete(key)
          if (removedBy === "the old broker's stop" && name === 'old' && key === 'removed') removed.abort()
        }
      }
      const transport: BroadcastTransport = {
        send,
        sendBinary: (key, payload) => send(`binary:${key}`, payload),
        listen,
        listenBinary: (key, onMessage) => listen(`binary:${key}`, onMessage),
      }
      return transport
    }
    try {
      configureBroadcastTransport(createBroker('old'))
      const subscribers = [
        Broadcast.subscribe('first', () => {
          heard.push('first')
          if (removedBy === 'a callback on the new broker') removed.abort()
        }),
        Broadcast.subscribe('kept', () => heard.push('kept')),
        Broadcast.subscribe('removed', () => heard.push('removed'), { signal: removed.signal }),
      ]
      await Promise.all(subscribers.map(({ opened }) => opened))
      const next = createBroker('next')
      configureBroadcastTransport(next)
      for (const key of ['first', 'removed', 'kept']) await Broadcast.publish(key, 'later')
      for (const unsubscribe of subscribers) unsubscribe()

      expect(heard).toEqual(['first', 'first', 'kept'])
      expect(events.filter((event) => event.startsWith('start next'))).toEqual(['start next first', 'start next kept'])
    } finally {
      disposeBackend()
    }
  })
}

// A callback of an in-memory publish that adds listeners, replaces the in-memory backend with a transport and publishes
// on it at once: the listeners it added get that publish.
for (const kind of ['text', 'binary'] as const) {
  it(`a ${kind} Broadcast listener added as a transport replaces the in-memory backend gets the transport's first publish`, async () => {
    type Listener = (payload: never, info: { seq: number; timestamp: number }) => void
    const listeners = new Map<string, Set<Listener>>()
    let seq = 0
    const send = (key: string, payload: unknown) => {
      const info = { seq: ++seq, timestamp: Date.now() }
      for (const listener of listeners.get(key) ?? []) listener(payload as never, info)
      return info
    }
    const listen = (key: string, onMessage: Listener) => {
      const keyed = listeners.get(key) ?? new Set()
      listeners.set(key, keyed.add(onMessage))
      return () => keyed.delete(onMessage)
    }
    const transport: BroadcastTransport = {
      send,
      sendBinary: (key, payload) => send(`binary:${key}`, payload),
      listen,
      listenBinary: (key, onMessage) => listen(`binary:${key}`, onMessage),
    }
    const heard: Record<string, number[]> = {}
    const subscribe = (name: string, channel?: BroadcastChannel<number>) => {
      const hear = (n: number) => (heard[name] ??= []).push(n)
      const hearByte = (data: Uint8Array) => hear(data[0]!)
      if (kind === 'binary')
        return channel ? channel.subscribeBinary(hearByte) : Broadcast.subscribeBinary('news', hearByte)
      return channel ? channel.subscribe(hear) : Broadcast.subscribe<number>('news', hear)
    }
    const publish = (n: number) =>
      kind === 'text' ? Broadcast.publish('news', n) : Broadcast.publishBinary('news', new Uint8Array([n]))
    try {
      const first = new BroadcastChannel<number>({ key: 'news' })
      const fresh = new BroadcastChannel<number>({ key: 'news' })
      const subscribers = [subscribe('early', first)]
      let firstPublish: ReturnType<typeof publish> | undefined
      subscribers.push(
        Broadcast.subscribe('start', () => {
          subscribers.push(subscribe('late', first), subscribe('fresh', fresh), subscribe('static'))
          configureBroadcastTransport(transport)
          firstPublish = publish(1)
        }),
      )
      await Broadcast.publish('start', null)
      await firstPublish
      await publish(2)
      await Promise.all(subscribers.map(({ opened }) => opened))
      for (const unsubscribe of subscribers) unsubscribe()

      expect(heard).toEqual({ early: [1, 2], late: [1, 2], fresh: [1, 2], static: [1, 2] })
      expect([...listeners.values()].reduce((live, keyed) => live + keyed.size, 0)).toBe(0)
    } finally {
      disposeBackend()
    }
  })
}

// A broker that tells another key's subscribers that one joined from its listen(), or left from its stop, and a
// subscriber there that subscribes to the key once.
for (const announcedBy of ['listen', 'stop'] as const) {
  it(`a Broadcast subscribe from a message the broker sends in its ${announcedBy} gets one listener of its own`, async () => {
    type Listener = (payload: never, info: { seq: number; timestamp: number }) => void
    const listeners = new Map<string, Set<Listener>>()
    let seq = 0
    const send = (key: string, payload: unknown) => {
      const info = { seq: ++seq, timestamp: Date.now() }
      for (const listener of listeners.get(key) ?? []) listener(payload as never, info)
      return info
    }
    const listen = (key: string, onMessage: Listener) => {
      const keyed = listeners.get(key) ?? new Set()
      listeners.set(key, keyed.add(onMessage))
      if (announcedBy === 'listen' && key === 'chat') send('presence', JSON.stringify('joined'))
      return () => {
        keyed.delete(onMessage)
        if (announcedBy === 'stop' && key === 'chat') send('presence', JSON.stringify('left'))
      }
    }
    const transport: BroadcastTransport = {
      send,
      sendBinary: (key, payload) => send(`binary:${key}`, payload),
      listen,
      listenBinary: (key, onMessage) => listen(`binary:${key}`, onMessage),
    }
    const heard: string[] = []
    const second = Promise.withResolvers<Unsubscribe>()
    let resubscribed = false
    try {
      configureBroadcastTransport(transport)
      const presence = Broadcast.subscribe('presence', () => {
        if (resubscribed) return
        resubscribed = true
        second.resolve(Broadcast.subscribe<string>('chat', (data) => heard.push(`second ${data}`)))
      })
      const first = Broadcast.subscribe<string>('chat', (data) => heard.push(`first ${data}`))
      if (announcedBy === 'stop') first()
      const unsubscribeSecond = await second.promise
      await Promise.all([presence.opened, first.opened, unsubscribeSecond.opened])
      await Broadcast.publish('chat', 'one')
      for (const unsubscribe of [presence, first, unsubscribeSecond]) unsubscribe()

      expect(heard).toEqual(announcedBy === 'listen' ? ['first one', 'second one'] : ['second one'])
      expect([...listeners.values()].reduce((live, keyed) => live + keyed.size, 0)).toBe(0)
    } finally {
      disposeBackend()
    }
  })
}

// A broker whose listen() hands over two messages before it returns. The returned remover exists only once a replacing
// broker gets the subscriber.
for (const kind of ['text', 'binary'] as const) {
  for (const [stoppedBy, broker] of [
    ['its signal', 'the first broker'],
    ['its signal', 'a replacing broker'],
    ['the returned remover', 'a replacing broker'],
  ] as const) {
    it(`a ${kind} Broadcast subscriber stopped by ${stoppedBy} at the first message ${broker} hands over as it listens gets no other`, async () => {
      const createBroker = (handsOver: boolean): BroadcastTransport => {
        const listen =
          <Payload>(payloads: Payload[]) =>
          (_key: string, onMessage: (payload: Payload, info: { seq: number; timestamp: number }) => void) => {
            if (handsOver) payloads.forEach((payload, i) => onMessage(payload, { seq: i + 1, timestamp: 0 }))
            return () => {}
          }
        return {
          send: () => ({ seq: 1, timestamp: 0 }),
          sendBinary: () => ({ seq: 1, timestamp: 0 }),
          listen: listen(['1', '2']),
          listenBinary: listen([new Uint8Array([1]), new Uint8Array([2])]),
        }
      }
      const heard: [number, boolean][] = []
      const stopped = new AbortController()
      let unsubscribe: Unsubscribe | undefined
      const hear = (n: number | undefined) => {
        heard.push([n ?? 0, stopped.signal.aborted])
        if (stoppedBy === 'its signal') stopped.abort()
        else unsubscribe?.()
      }
      try {
        configureBroadcastTransport(createBroker(broker === 'the first broker'))
        const options = { signal: stopped.signal }
        unsubscribe =
          kind === 'text'
            ? Broadcast.subscribe<number>('news', hear, options)
            : Broadcast.subscribeBinary('news', (data) => hear(data[0]), options)
        if (broker === 'a replacing broker') {
          await unsubscribe.opened
          configureBroadcastTransport(createBroker(true))
        }

        expect(heard).toEqual([[1, false]])
      } finally {
        unsubscribe?.()
        disposeBackend()
      }
    })
  }
}

const REFUSAL = 'test refusal'

/** What a test does when the server reports a bug. */
let reportedBug: (() => void) | undefined
onBug(() => reportedBug?.())

/** A broker whose `listen()` for text is `listen`, and whose publishes are text 'news' to its listeners. */
function brokerListening(listen: BroadcastTransport['listen']): BroadcastTransport {
  return {
    send: () => ({ seq: 1, timestamp: 0 }),
    sendBinary: () => ({ seq: 1, timestamp: 0 }),
    listen,
    listenBinary: () => () => {},
  }
}

/** 'resolved', or the message of the refusal it rejected with. */
function outcome(opened: Promise<void>): Promise<string> {
  return opened.then(
    () => 'resolved',
    (err: Error) => (err.cause instanceof Error ? err.cause : err).message,
  )
}

/** How many `abort` listeners `signal` holds. */
function abortListeners(signal: AbortSignal): () => number {
  const held = new Set<unknown>()
  const { addEventListener, removeEventListener } = signal
  vi.spyOn(signal, 'addEventListener').mockImplementation((type, listener, options) => {
    if (type === 'abort') held.add(listener)
    addEventListener.call(signal, type, listener, options)
  })
  vi.spyOn(signal, 'removeEventListener').mockImplementation((type, listener, options) => {
    if (type === 'abort') held.delete(listener)
    removeEventListener.call(signal, type, listener, options)
  })
  return () => held.size
}

// A broker refuses a Broadcast subscriber, which is also removed: its `opened` keeps what came first.
for (const { order, listen, then, expected } of [
  {
    order: 'refused as it listens, then removed',
    listen: () => {
      throw new Error(REFUSAL)
    },
    then: (remove: Unsubscribe) => remove(),
    expected: REFUSAL,
  },
  {
    order: "refused later, then aborted by the refused listener's cleanup",
    listen: (stop: AbortController) => ({
      opened: Promise.reject(new Error(REFUSAL)),
      unsubscribe: () => stop.abort(),
    }),
    expected: REFUSAL,
  },
  {
    order: 'removed, then refused later',
    listen: (_stop: AbortController, refused: PromiseWithResolvers<void>) => ({
      opened: refused.promise,
      unsubscribe: () => {},
    }),
    then: (remove: Unsubscribe, refused: PromiseWithResolvers<void>) => {
      remove()
      refused.reject(new Error(REFUSAL))
    },
    expected: 'resolved',
  },
  {
    order: 'aborted as it listens, then refused',
    listen: (stop: AbortController) => {
      stop.abort()
      throw new Error(REFUSAL)
    },
    expected: 'resolved',
  },
  {
    order: 'refused as it listens, then aborted by `onBug` on the refusal',
    listen: (stop: AbortController) => {
      reportedBug = () => stop.abort()
      throw new Error(REFUSAL)
    },
    expected: REFUSAL,
  },
]) {
  it(`a Broadcast subscriber ${order}: its \`opened\` ${expected === REFUSAL ? 'rejects with the refusal' : 'resolves'}, and its signal keeps no listener`, async () => {
    const errors = vi.spyOn(console, 'error').mockImplementation(() => {})
    const stop = new AbortController()
    const refused = Promise.withResolvers<void>()
    const held = abortListeners(stop.signal)
    try {
      configureBroadcastTransport(brokerListening(() => listen(stop, refused)))
      const remove = Broadcast.subscribe('news', () => {}, { signal: stop.signal })
      then?.(remove, refused)

      expect(await outcome(remove.opened)).toBe(expected)
      expect(held()).toBe(0)
    } finally {
      reportedBug = undefined
      errors.mockRestore()
      vi.restoreAllMocks()
      disposeBackend()
    }
  })
}

it("a Broadcast subscriber that moved to a replacing broker ignores the first broker's later refusal", async () => {
  const errors = vi.spyOn(console, 'error').mockImplementation(() => {})
  const refused = Promise.withResolvers<void>()
  const heard: unknown[] = []
  const listeners = new Set<(payload: string, info: { seq: number; timestamp: number }) => void>()
  try {
    configureBroadcastTransport(brokerListening(() => ({ opened: refused.promise, unsubscribe: () => {} })))
    const remove = Broadcast.subscribe('news', (data) => heard.push(data))
    configureBroadcastTransport({
      ...brokerListening((_key, onMessage) => {
        listeners.add(onMessage)
        return () => listeners.delete(onMessage)
      }),
      send: (_key, payload) => {
        for (const listener of listeners) listener(payload, { seq: 1, timestamp: 0 })
        return { seq: 1, timestamp: 0 }
      },
    })
    refused.reject(new Error(REFUSAL))
    await Broadcast.publish('news', 'replaced')

    expect(await outcome(remove.opened)).toBe('resolved')
    expect(heard).toEqual(['replaced'])
    remove()
  } finally {
    errors.mockRestore()
    disposeBackend()
  }
})

// A broadcast's last server listener, removed once its broker refused it.
for (const { removedBy, listen } of [
  {
    removedBy: "the refused listener's cleanup",
    listen: (stop: AbortController) => ({
      opened: Promise.reject(new Error(REFUSAL)),
      unsubscribe: () => stop.abort(),
    }),
  },
  {
    removedBy: '`onBug` on a refusal as it listens',
    listen: (stop: AbortController) => {
      reportedBug = () => stop.abort()
      throw new Error(REFUSAL)
    },
  },
]) {
  it(`a broadcast's last server listener removed by ${removedBy}: its \`opened\` rejects with the refusal, and the broadcast ends with it`, async () => {
    const errors = vi.spyOn(console, 'error').mockImplementation(() => {})
    const stop = new AbortController()
    try {
      configureBroadcastTransport(brokerListening(() => listen(stop)))
      const broadcast = new BroadcastChannel<string>({ key: 'news' })
      const remove = broadcast.subscribe(() => {}, { signal: stop.signal })

      expect(await outcome(remove.opened)).toBe(REFUSAL)
      expect(((await broadcast.closed) as Error | undefined)?.cause).toMatchObject({ message: REFUSAL })
    } finally {
      reportedBug = undefined
      errors.mockRestore()
      disposeBackend()
    }
  })
}

it('a synchronous retry from `onBug` after a broker refusal runs after the refused listener is stopped', async () => {
  const errors = vi.spyOn(console, 'error').mockImplementation(() => {})
  const stop = new AbortController()
  const held = abortListeners(stop.signal)
  const trace: string[] = []
  const seen: unknown[] = []
  let receive: ((payload: string, info: { seq: number; timestamp: number }) => void) | undefined
  let attempt = 0
  let retry: Unsubscribe | undefined
  let reports = 0
  try {
    configureBroadcastTransport({
      ...brokerListening((_key, onMessage) => {
        const n = ++attempt
        trace.push(`listen ${n}`)
        if (receive) throw new Error('still registered')
        receive = onMessage
        const unsubscribe = () => {
          trace.push(`stop ${n}`)
          receive = undefined
          if (n === 1) stop.abort()
        }
        return n === 1 ? { opened: Promise.reject(new Error(REFUSAL)), unsubscribe } : unsubscribe
      }),
      send: (_key, payload) => {
        const info = { seq: 1, timestamp: 0 }
        receive?.(payload, info)
        return info
      },
    })
    reportedBug = () => {
      reports++
      if (reports === 1) retry = Broadcast.subscribe('news', (value) => seen.push(value))
    }
    const first = Broadcast.subscribe('news', () => {}, { signal: stop.signal })

    expect(await outcome(first.opened)).toBe(REFUSAL)
    expect(retry).toBeDefined()
    expect(await outcome(retry!.opened)).toBe('resolved')
    await Broadcast.publish('news', 42)

    expect(trace).toEqual(['listen 1', 'stop 1', 'listen 2'])
    expect(seen).toEqual([42])
    expect(reports).toBe(1)
    expect(held()).toBe(0)
    retry!()
  } finally {
    reportedBug = undefined
    errors.mockRestore()
    disposeBackend()
  }
})
