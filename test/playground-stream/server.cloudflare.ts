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
  scale: { weur: 1 },
  context: (request) => {
    const user = request.headers.get('x-test-user')
    return user === null ? {} : { user }
  },
})
/** The Durable Object `scale: { weur: 1 }` routes every session to. */
const SESSIONS_OBJECT = 'telefunc-shard-weur-0'

class TelefuncDurableObject extends tf.TelefuncDurableObject {
  private readonly app = new Hono()

  constructor(ctx: DurableObjectState, env: Env) {
    super(ctx, env)
    mountTestControl(this.app, this)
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
  if (new URL(request.url).pathname.startsWith('/api/')) {
    const sessions = env.TelefuncDurableObject.get(env.TelefuncDurableObject.idFromName(SESSIONS_OBJECT))
    // The Workers types' own `Request` and `Response`, which are the DOM's at runtime.
    return (await sessions.fetch(request as never)) as unknown as Response
  }
  return (await tf.serve({ request, env })) ?? vikeFetch(request, env, ctx)
}
