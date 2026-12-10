// `pnpm preview:cloudflare`'s server entry, in place of +server.ts (vite.config.ts): the same telefunctions and test routes
// on Cloudflare Workers.
export { TelefuncDurableObject }
export default { fetch }

import type {
  DurableObjectNamespace,
  DurableObjectState,
  ExecutionContext,
} from '@cloudflare/workers-types/experimental'
import vike from 'vike/fetch'
import { Hono } from 'hono'
import { config, onBug } from 'telefunc'
import { Telefunc } from 'telefunc/cloudflare'
import { cleanupState } from './cleanup-state'
import { PING_INTERVAL_MS } from './laneEnv'
import { mountTestControl, onTelefuncRequest } from './testControl'
import { telefunctions } from './pages/rxjs/client/telefunctions'

type Env = { TelefuncDurableObject: DurableObjectNamespace }

config.channel.pingInterval = PING_INTERVAL_MS
config.shield = true
// A lane reaching a channel limit sets it low, e.g. `{"maxMemory":2097152}`.
if (process.env.CHANNEL_CONFIG) Object.assign(config.channel, JSON.parse(process.env.CHANNEL_CONFIG))

addEventListener('unhandledrejection', (event) => {
  cleanupState[`unhandledRejection:${String(event.reason)}`] = 'reported'
})

onBug((err) => {
  cleanupState[`bug:${err instanceof Error ? err.message : String(err)}`] = 'reported'
})

// Every session in one Durable Object, which the test routes reach too: what a telefunction records and the
// actions it leaves are in its memory.
const tf = new Telefunc({
  telefunctions,
  scale: { weur: 1 },
  context: (request) => {
    const user = request.headers.get('x-test-user')
    return user === null ? {} : { user }
  },
})
/** The Durable Object `scale: { weur: 1 }` routes every session to. */
const SESSIONS_OBJECT = 'telefunc-shard-weur-0'
/** Another Durable Object of the same isolate, whose `/api/other-object/*` routes the GC test reaches. */
const OTHER_OBJECT = 'telefunc-shard-weur-other'

class TelefuncDurableObject extends tf.TelefuncDurableObject {
  private readonly app = new Hono()
  /** What this object's GcRegistry waits on, and what forgets it. */
  private held: { value: object; forget: () => void } | null = null

  constructor(ctx: DurableObjectState, env: Env) {
    super(ctx, env)
    mountTestControl(this.app, this)
    // While it holds a value, this object's GcRegistry scans on a timer of this object's.
    this.app.post('/api/other-object/gc/hold', (c) => {
      const { gcRegistry } = this as unknown as {
        gcRegistry: { register(target: object, close: () => void): () => void }
      }
      const value = {}
      this.held ??= { value, forget: gcRegistry.register(value, () => {}) }
      return c.json({ ok: true })
    })
    this.app.post('/api/other-object/gc/release', (c) => {
      this.held?.forget()
      this.held = null
      return c.json({ ok: true })
    })
    this.app.all('/_telefunc', async (c) => {
      const tested = await onTelefuncRequest(c)
      if (tested instanceof Response) return tested
      return super.fetch(tested ?? c.req.raw)
    })
  }

  fetch(request: Request) {
    return this.app.fetch(request)
  }
}

// vike/fetch is typed for universal-middleware, and is a Cloudflare handler at runtime.
const vikeFetch = vike.fetch as unknown as (request: Request, env: Env, ctx: ExecutionContext) => Promise<Response>

async function fetch(request: Request, env: Env, ctx: ExecutionContext): Promise<Response> {
  const { pathname } = new URL(request.url)
  if (pathname.startsWith('/api/')) {
    const name = pathname.startsWith('/api/other-object/') ? OTHER_OBJECT : SESSIONS_OBJECT
    const object = env.TelefuncDurableObject.get(env.TelefuncDurableObject.idFromName(name))
    // The Workers types' own `Request` and `Response`, which are the DOM's at runtime.
    return (await object.fetch(request as never)) as unknown as Response
  }
  return (await tf.serve({ request, env })) ?? vikeFetch(request, env, ctx)
}
