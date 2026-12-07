import { describe, expect, it, vi } from 'vitest'
import { Hono } from 'hono'
import { Telefunc } from '../../../serve/node.js'
import { createClient } from '../../../client/createClient.js'
import { close } from '../../../client/close.js'
import { getContext, provideTelefuncContext } from './getContext.js'

// Its own file, so its own process: the app imports neither `telefunc/async_hooks` nor anything else that keeps context.

type AppContext = { user: string; requestId?: string; db?: string; extra?: string }

const tick = () => new Promise((resolve) => setTimeout(resolve, Math.random() * 5))
const user = () => getContext<AppContext>().user

// An app whose middleware provides the user once, before `serve()` and before its pages call the bound `api`.
function createApp(
  serve: (telefunc: Telefunc, request: Request) => Promise<Response | undefined> = (telefunc, request) =>
    telefunc.serve({ request }),
) {
  const log: string[] = []
  const signals: AbortSignal[] = []
  const telefunctions = {
    async whoami() {
      await tick()
      const { user, requestId, onClose, signal } = getContext<AppContext>()
      onClose(() => log.push(`closed:${getContext<AppContext>().user}`))
      signals.push(signal)
      return { user, requestId: requestId ?? null }
    },
    async *rows() {
      try {
        await tick()
        yield user()
        await tick()
        yield user()
      } finally {
        await tick()
        log.push(`rows closed:${user()}`)
      }
    },
    async nested() {
      await tick()
      return provideTelefuncContext({ extra: 'extra' }, async () => {
        await tick()
        const { user, extra, signal, onClose } = getContext<AppContext>()
        onClose(() => log.push(`nested closed:${getContext<AppContext>().extra}`))
        return { user, extra, signal: signal instanceof AbortSignal }
      })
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
  app.use('*', async (_c, next) => {
    await tick()
    await next()
  })
  app.all('/_telefunc', async (c) => (await serve(telefunc, c.req.raw)) ?? c.notFound())
  app.get('/ssr', async (c) => {
    await tick()
    return c.json(await api.whoami())
  })
  // The browser's client, calling over HTTP.
  const http = (user: string, headers: Record<string, string> = {}) =>
    createClient<typeof telefunctions>({
      url: 'http://localhost/_telefunc',
      headers: { 'x-user': user, ...headers },
      fetch: async (input, init) => app.fetch(new Request(input, init)),
    })
  const ssr = async (user: string): Promise<{ user: string; requestId: string | null }> =>
    (await app.request('/ssr', { headers: { 'x-user': user } })).json()
  return { api, http, ssr, log, signals }
}

describe('provideTelefuncContext(context, next) in a middleware', () => {
  it('reaches serve() and a bound call made after an `await`, with the call’s own onClose() and signal', async () => {
    const { http, ssr, log, signals } = createApp()
    expect(await http('alice').whoami()).toMatchObject({ user: 'alice', requestId: null })
    expect(await ssr('bob')).toEqual({ user: 'bob', requestId: null })
    await tick()
    expect(log).toEqual(['closed:alice'])
    expect(signals.map((signal) => signal.aborted)).toEqual([true, false])
  })

  it("merges with serve()'s context, which overrides its keys for that call only", async () => {
    const outer: string[] = []
    const { http } = createApp(async (telefunc, request) => {
      const override = request.headers.get('x-override')
      const response = await telefunc.serve({ request, context: override ? { user: override } : { requestId: 'r1' } })
      outer.push(user())
      return response
    })
    expect(await http('alice').whoami()).toMatchObject({ user: 'alice', requestId: 'r1' })
    expect(await http('alice', { 'x-override': 'admin' }).whoami()).toMatchObject({ user: 'admin', requestId: null })
    expect(outer).toEqual(['alice', 'alice'])
  })

  it("keeps the HTTP call's user, onClose() and signal in a provider inside a telefunction", async () => {
    const { http, log } = createApp()
    expect(await http('alice').nested()).toMatchObject({ user: 'alice', extra: 'extra', signal: true })
    await tick()
    expect(log).toEqual(['nested closed:extra'])
  })
})

describe('a bound generator', () => {
  it('runs with the context of its call, wherever it is read and closed', async () => {
    const { api, log } = createApp()
    const rows = await provideTelefuncContext({ user: 'alice' }, () => api.rows())
    await provideTelefuncContext({ user: 'bob' }, async () => {
      expect(await rows.next()).toEqual({ value: 'alice', done: false })
      expect(await rows.next()).toEqual({ value: 'alice', done: false })
      await close(rows)
    })
    expect(log).toEqual(['rows closed:alice'])

    const contextFree = await api.rows()
    await provideTelefuncContext({ user: 'bob' }, async () => {
      await expect(contextFree.next()).rejects.toThrow('Cannot access context object')
    })
  })

  it('streamed over HTTP reads its context after each `await`', async () => {
    const { http } = createApp()
    const rows: string[] = []
    for await (const row of http('alice').rows()) rows.push(row)
    expect(rows).toEqual(['alice', 'alice'])
  })
})

it('keeps concurrent requests apart', async () => {
  const { http, ssr } = createApp()
  const users = ['alice', 'bob', 'carol']
  const calls = [1, 2, 3].flatMap(() =>
    users.flatMap((user) => [
      { user, result: http(user).whoami() },
      { user, result: ssr(user) },
    ]),
  )
  const mixedUp = await Promise.all(calls.map(async ({ user, result }) => (await result).user !== user))
  expect(mixedUp).toEqual(Array(18).fill(false))
})

it('shares one context between two copies of this version', async () => {
  const shared = (globalThis as { _telefunc?: unknown })._telefunc
  ;(globalThis as { _telefunc?: unknown })._telefunc = {}
  try {
    vi.resetModules()
    await import('../async_hooks.js')
    const first = await import('./getContext.js')
    vi.resetModules()
    const second = await import('./getContext.js')
    expect(() => second.getContext()).toThrow('Make sure to call provideTelefuncContext()')
    const locale = await first.provideTelefuncContext({ locale: 'fr' }, async () => {
      await tick()
      return second.getContext<{ locale: string }>().locale
    })
    expect(locale).toBe('fr')
  } finally {
    ;(globalThis as { _telefunc?: unknown })._telefunc = shared
  }
})
