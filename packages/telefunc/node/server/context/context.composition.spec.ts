import { expect, it, vi } from 'vitest'
import { createElement, type ReactElement } from 'react'
import { renderToStream } from 'react-streaming/server'
import { Hono } from 'hono'
import { Telefunc } from '../../../serve/node.js'
import { createClient } from '../../../client/createClient.js'
import { useData } from '../../react-streaming/useData.js'
import { TelefuncSSR } from '../../react-streaming/useTelefuncContext.js'
import type { ServeContext } from '../telefunc.js'
import { getContext, provideTelefuncContext } from './getContext.js'
import { Broadcast, BroadcastChannel } from '../../../wire-protocol/channel/server/ServerBroadcast.js'
import {
  DefaultBroadcastAdapter,
  getBroadcastAdapter,
  _resetBroadcastAdapterForTesting,
  type BroadcastTransport,
} from '../../../wire-protocol/broadcast/broadcastAdapter.js'

// After an e2e build, `node_modules` points to that app's server entry, whose `.telefunc.js` files would replace these.
vi.mock('@brillout/vite-plugin-server-entry/runtime', () => ({ importServerProductionEntry: async () => false }))

type AppContext = { user: string; role?: string; locale?: string }

const tick = () => new Promise((resolve) => setTimeout(resolve, Math.random() * 5))

async function whoami() {
  await tick()
  const { user, role } = getContext<AppContext>()
  return role ? `${user} (${role})` : user
}

function userOrNone() {
  try {
    return getContext<AppContext>().user
  } catch {
    return 'none'
  }
}

// An app whose middleware provides the user once, before `serve()` and before its pages call the bound `api`.
function createApp(serveContext?: (request: Request) => ServeContext) {
  const log: string[] = []
  let locale = 'en'
  const telefunctions = {
    async whoami() {
      await tick()
      locale = 'fr'
      const { user, role, locale: read, onClose, signal } = getContext<AppContext>()
      onClose(() => log.push(`closed:${getContext<AppContext>().user}`))
      return { user, role: role ?? null, locale: read ?? null, signal: signal instanceof AbortSignal }
    },
  }
  const api = createClient<typeof telefunctions>()
  const telefunc = new Telefunc({ telefunctions, client: api })
  const app = new Hono()
  app.use('*', async (c, next) => {
    await tick()
    const user = c.req.header('x-user')
    if (!user) return next()
    const context = {
      user,
      role: 'member',
      get locale() {
        return locale
      },
    }
    return provideTelefuncContext(context, next)
  })
  app.all('/_telefunc', async (c) => {
    const response = await telefunc.serve({ request: c.req.raw, context: serveContext?.(c.req.raw) })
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
  return { api, http, ssr, log }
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

it('composes nested `provideTelefuncContext(context, fn)` calls: the inner keys win, getters stay getters, and the outer context comes back on return', async () => {
  let locale = 'en'
  const settings = {
    get locale() {
      return locale
    },
  }
  const read = await provideTelefuncContext({ user: 'alice', role: 'member' }, async () => {
    const inner = await provideTelefuncContext({ user: 'bob' }, () =>
      provideTelefuncContext(settings, async () => {
        await tick()
        locale = 'fr'
        const { user, role, locale: read } = getContext<AppContext>()
        return { user, role, locale: read }
      }),
    )
    return { inner, afterReturn: await whoami() }
  })
  expect(read).toEqual({
    inner: { user: 'bob', role: 'member', locale: 'fr' },
    afterReturn: 'alice (member)',
  })
})

it('composes `serve({ context })` with `provideTelefuncContext(context, next)` in a middleware, which also reaches a bound call made after an `await`', async () => {
  const { http, ssr, log } = createApp((request) =>
    request.headers.get('x-user') === 'alice' ? { role: 'admin' } : {},
  )
  expect(await http('alice').whoami()).toMatchObject({ user: 'alice', role: 'admin', locale: 'fr', signal: true })
  expect(await http('bob').whoami()).toMatchObject({ user: 'bob', role: 'member', locale: 'fr', signal: true })
  expect(await ssr('carol')).toEqual({ user: 'carol', role: 'member', locale: 'fr', signal: true })
  await vi.waitFor(() => expect(log.sort()).toEqual(['closed:alice', 'closed:bob']))
})

it('reaches a bound call from `provideTelefuncContext(context)` in a middleware, but not `serve()`, since on Node 22 it can outlive its request on a reused connection', async () => {
  const warn = vi.spyOn(console, 'warn').mockImplementation(() => {})
  const telefunctions = {
    async whoami() {
      await tick()
      const { user, role } = getContext<AppContext>()
      return { user: user ?? null, role: role ?? null }
    },
  }
  const api = createClient<typeof telefunctions>()
  const telefunc = new Telefunc({ telefunctions, client: api })
  const app = new Hono()
  app.use('*', async (c, next) => {
    await tick()
    provideTelefuncContext({ user: c.req.header('x-user') })
    await next()
  })
  app.all(
    '/_telefunc',
    async (c) => (await telefunc.serve({ request: c.req.raw, context: { role: 'member' } })) ?? c.notFound(),
  )
  app.get('/ssr', async (c) => {
    await tick()
    return c.json(await api.whoami())
  })
  const http = (path: string) =>
    createClient<typeof telefunctions>({
      url: `http://localhost${path}`,
      headers: { 'x-user': 'alice' },
      fetch: async (input, init) => app.fetch(new Request(input, init)),
    })
  expect(await http('/_telefunc').whoami()).toMatchObject({ user: null, role: 'member' })
  expect(await (await app.request('/ssr', { headers: { 'x-user': 'bob' } })).json()).toEqual({
    user: 'bob',
    role: null,
  })
  expect(warn).toHaveBeenCalledOnce()
  warn.mockRestore()
})

it('keeps the context of a request for a nested `provideTelefuncContext(context, fn)` and for a bound call made once the request has ended', async () => {
  let afterEnd: string | null = null
  const telefunctions = {
    async whoami() {
      return getContext<AppContext>().user
    },
    async visit() {
      const outer = getContext<AppContext>()
      outer.onClose(async () => {
        await tick()
        afterEnd = await api.whoami().catch((err: Error) => err.message)
      })
      const inner = provideTelefuncContext({ locale: 'fr' }, () => getContext<AppContext>())
      return { user: inner.user, locale: inner.locale, signal: inner.signal === outer.signal }
    },
  }
  const api = createClient<typeof telefunctions>()
  const telefunc = new Telefunc({ telefunctions, client: api })
  const app = new Hono()
  app.all(
    '/_telefunc',
    async (c) => (await telefunc.serve({ request: c.req.raw, context: { user: 'alice' } })) ?? c.notFound(),
  )
  const http = createClient<typeof telefunctions>({
    url: 'http://localhost/_telefunc',
    fetch: async (input, init) => app.fetch(new Request(input, init)),
  })
  expect(await http.visit()).toMatchObject({ user: 'alice', locale: 'fr', signal: true })
  await vi.waitFor(() => expect(afterEnd).toBe('alice'))
})

it("on Deno, where Telefunc doesn't use AsyncLocalStorage (https://github.com/denoland/deno/issues/37184), provides the context until the first `await`", async () => {
  vi.stubGlobal('Deno', {})
  try {
    // It can't turn AsyncLocalStorage on.
    await import('../async_hooks.js')
    const errorOf = (fn: () => unknown) => {
      try {
        fn()
      } catch (err) {
        return (err as Error).message
      }
    }
    const telefunctions = {
      async whoami() {
        const { user } = getContext<AppContext>()
        await tick()
        return { user, afterAwait: errorOf(getContext) }
      },
    }
    const telefunc = new Telefunc({ telefunctions })
    const app = new Hono()
    app.all(
      '/_telefunc',
      async (c) => (await telefunc.serve({ request: c.req.raw, context: { user: 'alice' } })) ?? c.notFound(),
    )
    const http = createClient<typeof telefunctions>({
      url: 'http://localhost/_telefunc',
      fetch: async (input, init) => app.fetch(new Request(input, init)),
    })
    expect(await http.whoami()).toMatchObject({
      user: 'alice',
      afterAwait: expect.stringContaining('denoland/deno/issues/37184'),
    })
    expect(provideTelefuncContext({ user: 'bob' }, () => getContext<AppContext>().user)).toBe('bob')
    await expect(
      provideTelefuncContext({ user: 'bob' }, async () => {
        await tick()
        return getContext()
      }),
    ).rejects.toThrow('denoland/deno/issues/37184')
    expect(() => provideTelefuncContext({ user: 'carol' })).toThrow('denoland/deno/issues/37184')
  } finally {
    vi.unstubAllGlobals()
  }
})

it('composes `<TelefuncSSR context>` for the telefunctions that `useData()` calls', async () => {
  const telefunction = Object.assign(whoami, { _key: 'whoami' })
  const Page = () => createElement('p', null, useData(telefunction))
  const render = async (element: ReactElement) => {
    const { readable } = await renderToStream(element, { webStream: true, disable: true })
    return new Response(readable).text()
  }
  const element = createElement(TelefuncSSR, { context: { role: 'admin' }, children: createElement(Page) })
  const html = await provideTelefuncContext({ user: 'alice', role: 'member' }, () => render(element))
  expect(html).toContain('<p>alice (admin)</p>')
  expect(await render(createElement(Page))).toContain('<p></p>')
  expect(await provideTelefuncContext({ user: 'alice' }, () => render(createElement(Page)))).toContain('<p>alice</p>')
  const legacy = async () => {
    await tick()
    provideTelefuncContext({ user: 'dave' })
    return render(createElement(Page))
  }
  expect(await legacy()).toContain('<p>dave</p>')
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

it("runs Broadcast callbacks without the context of the request that opened the broadcast transport's connection", async () => {
  // A broker connection whose messages arrive, as a socket's do, in the context of the code that opened it.
  const createBroker = () => {
    const listeners = new Map<string, (payload: never, info: { seq: number; timestamp: number }) => void>()
    const inbox: (() => void)[] = []
    const connectedAs: string[] = []
    let wake: (() => void) | undefined
    let seq = 0
    const connect = async () => {
      for (;;) {
        for (const deliver of inbox.splice(0)) {
          connectedAs.push(userOrNone())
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
    return { transport, connect, connectedAs }
  }
  const previous = getBroadcastAdapter()
  try {
    for (const connectedBy of ['bob', 'dave']) {
      const broker = createBroker()
      _resetBroadcastAdapterForTesting(new DefaultBroadcastAdapter(broker.transport))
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
      expect(broker.connectedAs).toEqual(connectedBy === 'dave' ? ['dave', 'dave'] : ['none', 'none'])
    }
  } finally {
    _resetBroadcastAdapterForTesting(previous)
  }
})
