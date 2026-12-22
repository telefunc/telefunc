import { Hono } from 'hono'
import vike from '@vikejs/hono'
import { Broadcast, config } from 'telefunc'
import { Telefunc } from 'telefunc/cloudflare'
import type { RpcTarget } from 'cloudflare:workers'
import type { DurableStorage } from 'telefunc/__internal'
import { authorityCalls, authorityClocks } from './pages/room/authorityCalls'
import { webSocketUplinkCounts } from './pages/room/webSocketUplinkCounts'
import {
  LAPSED_PRESENCE_REFUSED_FOR_MS,
  LAPSED_PRESENCE_RECORDED_AGAIN_WITHIN_MS,
  lapsedPresences,
} from './pages/lapsed-presence/presenceRecords'
import { heldDeliveries } from './pages/refused-delivery/heldDeliveries'
import { present, textAt } from '../checked'

const tf = new Telefunc({
  scale: 5,
  context(request) {
    const user = request.headers.get('x-test-user')
    return user === null ? {} : { user }
  },
})

export type WorkerStorage<T extends DurableStorage = DurableObjectState['storage']> = T

config.channel = {
  reconnectTimeout: 5_000,
  pingInterval: 2_000,
}

// Cloudflare requires Durable Object classes to be named exports of the worker entry.
// `wrangler.jsonc`'s `main: "vike:server"` re-exports everything from this file,
// so these reach Cloudflare's binding resolver intact.
export class TelefuncDurableObject extends withTestRpcs(tf.TelefuncDurableObject) {
  private region: string | null = null
  override async fetch(request: Request) {
    this.region = request.headers.get('x-telefunc-broadcast-bucket') ?? this.region
    return super.fetch(request)
  }
  override webSocketMessage(ws: WebSocket, message: string | ArrayBuffer) {
    webSocketUplinkCounts.messages++
    if (isUplinkFin(message)) webSocketUplinkCounts.fins++
    return super.webSocketMessage(ws, message)
  }
  override telefuncLink(): SessionLink {
    const link = super.telefuncLink()
    // The session's own link class, so that a delivery refused here fails as one the
    // session threw on.
    const SessionLink = link.constructor as new (receive: (frame: Frame) => unknown) => SessionLink
    const trace = (frame: Frame) => this.trace(frame)
    const effectOf = (frame: Frame) => this.testEffect(frame)
    return new (class extends SessionLink {
      override take(frames: Frame[]) {
        frames.forEach(trace)
        // A batch no test acts on goes to the session as it came.
        if (frames.every((frame) => effectOf(frame) === null)) return link.take(frames)
        return super.take(frames)
      }
    })(async (frame) => {
      await effectOf(frame)?.()
      const [answer] = await link.take([frame])
      if (answer.ok) return answer.value
      throw answer.error.error
    })
  }

  /** Test-only: records the forwards and deliveries of the message `/__region-trace` names. */
  private trace(frame: Frame): void {
    if (frame.kind === 'forward' && isTraced(frame.delivery)) {
      regionTrace.forwards.push({ members: frame.members })
    }
    if (frame.kind === 'deliver' && isTraced(frame.delivery)) {
      regionTrace.deliveries.push({ member: this.ctx.id.toString(), region: this.region })
    }
  }

  /** Test-only: what the session does to a delivery a test acts on before it takes it, or
   *  null for any other frame. */
  private testEffect(frame: Frame): (() => unknown) | null {
    if (frame.kind !== 'deliver') return null
    const { delivery } = frame
    const refused = delivery.routes.find(({ key }) => key.startsWith('refused-delivery:'))?.key
    const refuses = refused !== undefined && payloadText(delivery).includes('refused')
    if (refuses && !refusedDeliveries.has(refused)) {
      return () => {
        refusedDeliveries.add(refused)
        throw new Error('Test: the session refused the delivery')
      }
    }
    if (this.region !== 'wnam') return null
    // The session in wnam dies on a `killed-session:` key's message 'kill'.
    const killed = delivery.routes.some(({ key }) => key.startsWith('killed-session:'))
    if (killed && payloadText(delivery).includes('kill')) {
      return () => this.ctx.abort('Test: the session was killed')
    }
    // The session in wnam takes none of a key's deliveries while its page holds them.
    const held = heldDeliveries.get(delivery.routes[0]?.key ?? '')
    if (held === undefined) return null
    return () => held.promise
  }

  // Test-only: the Room Durable Objects called while `/__room-calls` traces, by name, with the room a listing call names.
  override async telefuncDurableObjectCall(name: string, method: string, args: unknown[]) {
    const room = name === 'room-directory' ? args[0] : null
    const object = this.ctx.id.name ?? null
    const inbox = method === 'registerRoute' && textAt(args[0], 'laneKey').startsWith('inbox:')
    roomCalls?.push({ object, method: inbox ? 'registerRoute(inbox)' : method, room })
    // Test-only: the next call a test set up for this room is refused, or held until it releases it.
    const next = object !== null ? authorityCalls.get(object) : undefined
    if (object !== null && next !== undefined && next.matches(method, args)) {
      if (next.kind === 'refuse') {
        authorityCalls.delete(object)
        throw new Error(next.refusal)
      }
      next.reached.resolve()
      await next.release
      if (authorityCalls.get(object) === next) authorityCalls.delete(object)
    }
    // Test-only: the room's authority reads its clock ahead by what a test set, while it serves the call.
    const ahead = object !== null ? authorityClocks.get(object) : undefined
    const call = () => super.telefuncDurableObjectCall(name, method, args)
    if (name === 'telefunc:broadcast') {
      return this.tracePresence(method, args[0] as PresenceRequest, call)
    }
    return ahead === undefined ? await call() : await withClockAhead(ahead, call)
  }

  private async tracePresence(method: string, request: PresenceRequest, call: () => Promise<unknown>) {
    if (method === 'telefuncBroadcastHold') {
      if (request.key.startsWith('refused-presence:') && !refusedPresences.has(request.key)) {
        refusedPresences.add(request.key)
        throw new Error('Test: the authority refused the presence')
      }
      const held = await call()
      if (held !== 'registered' || !request.key.startsWith('lapsed-presence:')) return held
      const { key, lease } = request
      const first = lapsedPresences.get(key)
      if (first === undefined) {
        lapsedPresences.set(key, { lease, recordedAt: Date.now(), rerecorded: false })
        // Keep this authority resident so the test measures lapse and recovery in the same run.
        const delay = LAPSED_PRESENCE_RECORDED_AGAIN_WITHIN_MS
        this.ctx.waitUntil(new Promise((resolve) => setTimeout(resolve, delay)))
      } else if (first.lease === lease) {
        first.rerecorded = true
      }
      return held
    }
    if (method === 'telefuncBroadcastRenew') {
      const first = lapsedPresences.get(request.key)
      if (first?.lease === request.lease) {
        const sinceRecorded = Date.now() - first.recordedAt
        if (sinceRecorded < LAPSED_PRESENCE_REFUSED_FOR_MS) {
          throw new Error('Test: the authority refused the refresh')
        }
      }
    }
    return call()
  }
}
export { TodoListDurableObject } from './database/todoItems'

// The Durable Object's Broadcast RPCs and extension Durable Object RPCs, which its public type doesn't name.
type PresenceRequest = { key: string; lease: string }
type DeliveryRequest = { routes: { key: string }[]; payload: string | Uint8Array }
type Frame =
  | { kind: 'forward'; delivery: DeliveryRequest; members: string[] }
  | { kind: 'deliver'; delivery: DeliveryRequest }
  | { kind: 'call' | 'publish' }
type TakeAnswer = { ok: true; value: unknown } | { ok: false; error: { error: unknown } }
type SessionLink = RpcTarget & { take(frames: Frame[]): Promise<TakeAnswer[]> }

type TelefuncDurableObjectWithRpcs = new (
  ctx: DurableObjectState,
  env: Env,
) => InstanceType<typeof tf.TelefuncDurableObject> & {
  fetch(request: Request): Promise<Response>
  webSocketMessage(ws: WebSocket, message: string | ArrayBuffer): void | Promise<void>
  telefuncLink(): SessionLink
  telefuncDurableObjectCall(name: string, method: string, args: unknown[]): Promise<unknown>
}

function withTestRpcs(base: typeof tf.TelefuncDurableObject): TelefuncDurableObjectWithRpcs {
  if (!servesTestRpcs(base)) {
    throw new Error('TelefuncDurableObject lacks an RPC method this one overrides')
  }
  return base
}
function servesTestRpcs(base: typeof tf.TelefuncDurableObject): base is TelefuncDurableObjectWithRpcs {
  const methods = ['fetch', 'webSocketMessage', 'telefuncLink', 'telefuncDurableObjectCall']
  return methods.every((method) => typeof Reflect.get(base.prototype, method) === 'function')
}
/** The page's FIN, a bare frame: [u8 tag 0x03 (TAG.FIN)][u16 channel 0][u32 seq 0]. */
function isUplinkFin(message: string | ArrayBuffer): boolean {
  if (typeof message === 'string' || message.byteLength !== 7) return false
  const bytes = new Uint8Array(message)
  return bytes[0] === 0x03 && bytes.subarray(1).every((byte) => byte === 0)
}

const realNow = Date.now
let callsAhead = 0
/** `work`, with `Date.now()` `ms` ahead of the real clock until it and every other call ahead settled. */
async function withClockAhead<T>(ms: number, work: () => Promise<T>): Promise<T> {
  callsAhead++
  Date.now = () => realNow() + ms
  try {
    return await work()
  } finally {
    if (--callsAhead === 0) Date.now = realNow
  }
}
const refusedPresences = new Set<string>()
const refusedDeliveries = new Set<string>()
let roomCalls: { object: string | null; method: string; room: unknown }[] | null = null

// Test-only: the Room deliveries of the message `/__region-trace` names, as the regions test counts them.
let tracedMessage: string | null = null
const regionTrace: { forwards: { members: string[] }[]; deliveries: { member: string; region: string | null }[] } = {
  forwards: [],
  deliveries: [],
}
function isTraced({ routes, payload }: DeliveryRequest): boolean {
  if (tracedMessage === null || !routes.some(({ key }) => key.startsWith('__telefunc_room__:'))) return false
  return payloadText({ routes, payload }).includes(tracedMessage)
}
function payloadText({ payload }: DeliveryRequest): string {
  return typeof payload === 'string' ? payload : new TextDecoder().decode(payload)
}
const TEST_COLO = /(?:^|;\s*)test-colo=([A-Z]+)/
const TEST_SESSION = /(?:^|;\s*)test-session=([\w-]+)/
// Test-only: a page's `test-colo` cookie names the Cloudflare colo its requests come
// from, and its `test-session` cookie the session token they are routed by, so that two
// pages reach one session Durable Object.
function withTestRouting(request: Request): Request {
  const cookie = request.headers.get('cookie') ?? ''
  const colo = TEST_COLO.exec(cookie)?.[1]
  let located = request
  if (colo) located = new Request(request, { cf: { ...request.cf, colo } })
  const session = TEST_SESSION.exec(cookie)?.[1]
  const url = new URL(located.url)
  if (session === undefined || !url.searchParams.has('session')) return located
  url.searchParams.set('session', session)
  return new Request(url, located)
}

const app = new Hono<{ Bindings: Env }>()
vike(app)

// Outside any session DO, as a cron trigger or a queue consumer publishes.
app.all('/__broadcast-publish-from-worker', async (c) => {
  await Broadcast.publish('worker-publish', { from: 'worker' })
  return c.body(null, 204)
})
// Test-only: publishes `?message=` to `?key=` from the Worker, and says whether publish() rejected, with what and why,
// and whether the cause has the mark Workers RPC gave the error where the session threw it.
app.all('/__refused-delivery-publish', async (c) => {
  const key = c.req.query('key')
  const message = c.req.query('message')
  if (key === undefined || message === undefined) return c.text('Pass a key and a message', 400)
  try {
    await Broadcast.publish(key, message)
    return c.json({ rejected: null, cause: null, causeRemote: null })
  } catch (error) {
    const cause = error instanceof Error ? error.cause : undefined
    const causeRemote = typeof cause === 'object' && cause !== null && 'remote' in cause ? cause.remote : null
    return c.json({ rejected: String(error), cause: String(cause), causeRemote })
  }
})
// Test-only: publishes `{ index }` to `?key=` from the Worker, lossy, for each index from
// `?from=` up to `?to=`, each once the last is accepted. Each message carries 32 KiB, so
// that a burst outruns a session that takes none.
app.all('/__lossy-burst', async (c) => {
  const key = present(c.req.query('key'), 'a key')
  const padding = 'x'.repeat(32 * 1024)
  for (let index = Number(c.req.query('from')); index < Number(c.req.query('to')); index++) {
    await Broadcast.publish(key, { index, padding }, { lossy: true })
  }
  return c.body(null, 204)
})
app.all('/__broadcast-subscribe-from-worker', (c) => {
  try {
    Broadcast.subscribe('worker-subscribe', () => {})
    return c.text('subscribed')
  } catch (error) {
    return c.text(String(error))
  }
})
// A Room Durable Object call before any .telefunc file loads, as a room's alarm() after the Worker restarts.
app.all('/__room-call-from-worker', async (c) => {
  const namespace = c.env.TelefuncDurableObject
  await namespace
    .get(namespace.idFromName('__telefunc_room__:x'))
    .telefuncDurableObjectCall('room', 'directoryGet', ['x'])
  return c.body(null, 204)
})
// Test-only: the run the backlog page asked for, as its telefunction recorded it; a POST says the page is stalled.
app.all('/backlog-run', async (c) => {
  const run = `backlog:${c.req.query('channel')}`
  if (c.req.method === 'POST') await c.env.TelefuncKV.put(`${run}:stalled`, 'true')
  return new Response(await c.env.TelefuncKV.get(run))
})
// Test-only: a PUT starts tracing the Room deliveries of `message`; a GET returns what was traced.
app.all('/__region-trace', (c) => {
  if (c.req.method === 'PUT') {
    tracedMessage = present(c.req.query('message'), 'a message')
    regionTrace.forwards.length = 0
    regionTrace.deliveries.length = 0
  }
  return c.json(regionTrace)
})
// Test-only: a PUT starts tracing Room's Durable Object calls; a GET returns them, and a DELETE stops as well.
app.all('/__room-calls', (c) => {
  if (c.req.method === 'PUT') roomCalls = []
  const calls = roomCalls
  if (c.req.method === 'DELETE') roomCalls = null
  return c.json(calls)
})
// Telefunc answers its requests and WebSocket upgrades; Vike renders the rest.
app.use(async (c, next) => {
  const response = await tf.serve({ request: withTestRouting(c.req.raw), env: c.env })
  if (response) return response
  await next()
})

export default { fetch: app.fetch } satisfies ExportedHandler<Env>
