import { describe, expect, it, vi } from 'vitest'
import { Hono } from 'hono'
import { Telefunc } from '../../../serve/node.js'
import { createClient } from '../../../client/createClient.js'
import { close } from '../../../client/close.js'
import { getContext, provideTelefuncContext, PROVIDED_CONTEXT } from './getContext.js'
import { getRawContext } from './context.js'

// Its own file, so its own process: the app imports neither `telefunc/async_hooks` nor anything else that keeps context.

type AppContext = { user: string; requestId?: string; db?: string; extra?: string }

const EXTENSION = Symbol.for('test.extension')
const HIDDEN_EXTENSION = Symbol('test.hiddenExtension')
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
      getRawContext()![EXTENSION] = 'extension'
      Object.defineProperty(getRawContext()!, HIDDEN_EXTENSION, { value: 'hidden extension', configurable: true })
      await tick()
      return provideTelefuncContext({ extra: 'extra' }, async () => {
        await tick()
        const { user, extra, signal, onClose } = getContext<AppContext>()
        onClose(() => log.push(`nested closed:${getContext<AppContext>().extra}`))
        const raw = getRawContext()!
        return {
          user,
          extra,
          signal: signal instanceof AbortSignal,
          extension: raw[EXTENSION],
          hiddenExtension: raw[HIDDEN_EXTENSION],
        }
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

  it('layers nested providers and restores the outer one on return and on throw', async () => {
    const next = async () => {
      await tick()
      return getContext<AppContext>()
    }
    await provideTelefuncContext({ db: 'db', user: 'anonymous' }, async () => {
      expect(await provideTelefuncContext({ user: 'alice' }, next)).toMatchObject({ db: 'db', user: 'alice' })
      expect(getContext<AppContext>()).toMatchObject({ db: 'db', user: 'anonymous' })
      const fail = async () => {
        await tick()
        throw new Error('next failed')
      }
      await expect(provideTelefuncContext({ user: 'alice' }, fail)).rejects.toThrow('next failed')
      expect(getContext<AppContext>()).toMatchObject({ db: 'db', user: 'anonymous' })
    })
  })

  it("keeps the HTTP call's user, onClose(), signal and extension keys in a provider inside a telefunction", async () => {
    const { http, log } = createApp()
    expect(await http('alice').nested()).toMatchObject({
      user: 'alice',
      extra: 'extra',
      signal: true,
      extension: 'extension',
      hiddenExtension: 'hidden extension',
    })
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
  const results = await Promise.all(
    [1, 2, 3].flatMap(() =>
      users.flatMap((user) => [
        http(user)
          .whoami()
          .then((result) => [user, result.user]),
        ssr(user).then((result) => [user, result.user]),
      ]),
    ),
  )
  expect(results.filter(([expected, actual]) => expected !== actual)).toEqual([])
  expect(results).toHaveLength(18)
})

// What a dependency's own copy of the published `telefunc@0.4.1` does with the objects all copies share.
function loadPublishedCopy() {
  const shared = ((globalThis as { _telefunc?: Record<string, any> })._telefunc ??= {})
  const syncState = (shared['context/sync.ts'] ??= { context: null })
  const restoreContext_sync = (context: object, fn: () => unknown) => {
    const previous = syncState.context
    syncState.context = context
    try {
      return fn()
    } finally {
      syncState.context = previous
    }
  }
  const globalObject = (shared['context.ts'] ??= {
    getContext: () => syncState.context,
    restoreContext: restoreContext_sync,
    provideTelefuncContext: null,
    neverRestored: true,
    isAsyncMode: false,
  })
  return {
    locale: () => globalObject.getContext()?.[PROVIDED_CONTEXT]?.locale,
    provideTelefuncContext: (context: object, fn: () => unknown) =>
      globalObject.restoreContext({ [PROVIDED_CONTEXT]: context }, fn),
  }
}

describe("a dependency's published Telefunc copy shares the app's context", () => {
  for (const dependencyFirst of [false, true]) {
    it(`when imported ${dependencyFirst ? 'before' : 'after'} the app's copy`, async () => {
      const shared = (globalThis as { _telefunc?: unknown })._telefunc
      ;(globalThis as { _telefunc?: unknown })._telefunc = {}
      vi.resetModules()
      try {
        let dependency = dependencyFirst ? loadPublishedCopy() : undefined
        const app = await import('./getContext.js')
        dependency ??= loadPublishedCopy()
        const locales = await app.provideTelefuncContext({ locale: 'fr' }, async () => {
          await tick()
          const outer = dependency.locale()
          const inner = dependency.provideTelefuncContext(
            { locale: 'de' },
            () => app.getContext<{ locale: string }>().locale,
          )
          return [outer, inner]
        })
        expect(locales).toEqual(['fr', 'de'])
      } finally {
        ;(globalThis as { _telefunc?: unknown })._telefunc = shared
      }
    })
  }
})
