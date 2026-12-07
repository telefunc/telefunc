import '../async_hooks.js'
import { expect, it } from 'vitest'
import { serve } from '../telefunc.js'
import { createClient } from '../../../client/createClient.js'
import { getContext, provideTelefuncContext } from './getContext.js'
import { getRawContext } from './context.js'
import { REQUEST_CONTEXT } from './requestContext.js'

// Its own file, so its own process: `telefunc/async_hooks` keeps every context in AsyncLocalStorage.

type AppContext = { user?: string; role?: string; extra?: string }

const tick = () => new Promise((resolve) => setTimeout(resolve))

it('starts each `provideTelefuncContext(context)` at the root afresh', () => {
  provideTelefuncContext({ user: 'alice', role: 'admin' })
  expect(getContext<AppContext>()).toMatchObject({ user: 'alice', role: 'admin' })
  provideTelefuncContext({ user: 'bob' })
  expect(getContext<AppContext>().user).toBe('bob')
  expect(getContext<AppContext>().role).toBe(undefined)
})

it('keeps the HTTP call when `provideTelefuncContext(context)` is called in a telefunction, for that call only', async () => {
  const telefunctions = {
    async provide() {
      provideTelefuncContext({ extra: 'extra' })
      await tick()
      const { extra, signal } = getContext<AppContext>()
      return { extra, signal: signal instanceof AbortSignal, request: getRawContext()![REQUEST_CONTEXT] !== undefined }
    },
    async read() {
      await tick()
      return getContext<AppContext>().extra ?? null
    },
  }
  const api = createClient<typeof telefunctions>({
    url: 'http://localhost/_telefunc',
    fetch: async (input, init) => {
      const response = await serve({ request: new Request(input, init), telefunctions })
      return new Response(response.getReadableWebStream(), { status: response.statusCode, headers: response.headers })
    },
  })
  expect(await api.provide()).toMatchObject({ extra: 'extra', signal: true, request: true })
  expect(await api.read()).toBe(null)
})
