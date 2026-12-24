// `pnpm preview:cloudflare`'s server entry, in place of +server.ts (vite.config.ts): the same telefunctions and test routes
// on Cloudflare Workers.
export { TelefuncDurableObject }
// A Hono app is a module Worker: its `fetch` answers each request.
export { worker as default }

import type { DurableObjectId, DurableObjectState } from '@cloudflare/workers-types/experimental'
import vike from '@vikejs/hono'
import { Hono } from 'hono'
import { config, onBug } from 'telefunc'
import { Telefunc } from 'telefunc/cloudflare'
import { cleanupState } from './cleanup-state'
import { PING_INTERVAL_MS } from './laneEnv'
import { mountTestControl, onTelefuncRequest } from './testControl'
import { telefunctions } from './pages/rxjs/client/telefunctions'

type Env = { TelefuncDurableObject: ObjectNamespace }
/** Of `DurableObjectNamespace`, what the test routes call, with the DOM's `Request` and `Response`, which the Workers
 *  types' own are at runtime. */
type ObjectNamespace = {
  idFromName(name: string): DurableObjectId
  get(id: DurableObjectId): { fetch(request: Request): Promise<Response> }
}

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

const worker = workerApp()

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

function workerApp() {
  const app = new Hono<{ Bindings: Env }>()
  app.all('/api/*', async (c) => {
    const name = c.req.path.startsWith('/api/other-object/') ? OTHER_OBJECT : SESSIONS_OBJECT
    const objects = c.env.TelefuncDurableObject
    return await objects.get(objects.idFromName(name)).fetch(c.req.raw)
  })
  // Telefunc answers its requests and WebSocket upgrades; Vike renders the rest.
  app.use(async (c, next) => {
    const response = await tf.serve({ request: c.req.raw, env: c.env })
    if (response) return response
    await next()
  })
  vike(app)
  return app
}
