import { Hono } from 'hono'
import vike from '@vikejs/hono'
import { Broadcast, config } from 'telefunc'
import { Telefunc } from 'telefunc/cloudflare'
import { exports, type RpcTarget } from 'cloudflare:workers'
import type { DurableStorage } from 'telefunc/__internal'
import { authorityCalls, authorityClocks } from './pages/room/authorityCalls'
import { heldDeliveries } from './pages/refused-delivery/heldDeliveries'
import { present } from '../checked'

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
// so these reach Cloudflare intact.
export class TelefuncDurableObject extends withTestRpcs(tf.TelefuncDurableObject) {
  private readonly run = crypto.randomUUID()
  private region: string | null = null
  override async fetch(request: Request) {
    const { name } = this.ctx.id
    if (name?.includes('refused-presence:') && !refusedConnections.has(name)) {
      refusedConnections.add(name)
      throw new Error('Test: the authority refused the connection')
    }
    this.region = request.headers.get('x-telefunc-broadcast-bucket') ?? this.region
    return super.fetch(request)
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
        if (frames.every((frame) => effectOf(frame) === null && !isRestart(frame))) return link.take(frames)
        return super.take(frames)
      }
    })(async (frame) => {
      await effectOf(frame)?.()
      const answering = link.take([frame])
      if (isRestart(frame)) this.resetOnce()
      const [answer] = await answering
      if (answer.ok) return answer.value
      throw answer.error.error
    })
  }

  /** A retry of the same publish must reach the next run. */
  private resetOnce(): void {
    const object = this.ctx.id.toString()
    if (resetObjects.has(object)) return
    resetObjects.set(object, this.run)
    this.ctx.abort('Test: the object was reset')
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
    const key = delivery.routes[0]?.key
    if (key?.startsWith('ended-connection:') && payloadText(delivery).includes('in flight')) {
      return async () => {
        await keyAuthority(key).telefuncDurableObjectCall('test:cut', '', [])
        throw new Error('Test: the session refused the delivery')
      }
    }
    const refused = delivery.routes.find(({ key }) => /^refused-delivery:|inbox:/.test(key))?.key
    const refuses = refused !== undefined && payloadText(delivery).includes('refused')
    if (refuses && !refusedDeliveries.has(refused)) {
      return () => {
        refusedDeliveries.add(refused)
        throw new Error('Test: the session refused the delivery')
      }
    }
    if (this.region !== 'wnam') return null
    // The session in wnam dies on the message 'kill' of a `killed-session:` or a `sessions:` key.
    const killed = delivery.routes.some(({ key }) => /^(killed-session|sessions):/.test(key))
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
    if (name === 'test:cut') {
      // The authority sees the failure first. The session learns of it when the authority resets.
      const [socket] = this.ctx.getWebSockets()
      return this.webSocketError(present(socket, 'the subscriber'))
    }
    if (name === 'test:reset') return this.resetOnce()
    if (name === 'test:restarted') {
      const before = resetObjects.get(this.ctx.id.toString())
      return before !== undefined && before !== this.run
    }
    const room = name === 'room-directory' ? args[0] : null
    const object = this.ctx.id.name ?? null
    const inbox = method === 'take' && JSON.stringify(args[1]).includes('inbox:')
    roomCalls?.push({ object, method: inbox ? 'take(inbox)' : method, room })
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
    return ahead === undefined ? await call() : await withClockAhead(ahead, call)
  }
}
export { TodoListDurableObject } from './database/todoItems'

// The Durable Object's Broadcast RPCs and extension Durable Object RPCs, which its public type doesn't name.
type DeliveryRequest = { routes: { key: string }[]; payload: string | Uint8Array }
type Frame =
  | { kind: 'forward'; delivery: DeliveryRequest; members: string[] }
  | { kind: 'deliver'; delivery: DeliveryRequest }
  | { kind: 'publish'; request: Pick<DeliveryRequest, 'payload'> }
  | { kind: 'call'; method: string; args: unknown[] }
type TakeAnswer = { ok: true; value: unknown } | { ok: false; error: { error: unknown } }
type SessionLink = RpcTarget & { take(frames: Frame[]): Promise<TakeAnswer[]> }

type TelefuncDurableObjectWithRpcs = new (
  ctx: DurableObjectState,
  env: Env,
) => InstanceType<typeof tf.TelefuncDurableObject> & {
  webSocketError(socket: WebSocket): void
  fetch(request: Request): Promise<Response>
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
  const methods = ['webSocketError', 'fetch', 'telefuncLink', 'telefuncDurableObjectCall']
  return methods.every((method) => typeof Reflect.get(base.prototype, method) === 'function')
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
const refusedConnections = new Set<string>()
const refusedDeliveries = new Set<string>()
const resetObjects = new Map<string, string>()
let roomCalls: { object: string | null; method: string; room: unknown }[] | null = null

// Test-only: the Room deliveries of the message `/__region-trace` names, as the regions test counts them.
let tracedMessage: string | null = null
const regionTrace: { forwards: { members: string[] }[]; deliveries: { member: string; region: string | null }[] } = {
  forwards: [],
  deliveries: [],
}
function isTraced({ routes, payload }: DeliveryRequest): boolean {
  if (tracedMessage === null || !routes.some(({ key }) => key.startsWith('__telefunc_room__:'))) return false
  return payloadText({ payload }).includes(tracedMessage)
}
function payloadText({ payload }: Pick<DeliveryRequest, 'payload'>): string {
  return typeof payload === 'string' ? payload : new TextDecoder().decode(payload)
}
/** Whether the frame publishes the 15th message of the page named `restart`. */
function isRestart(frame: Frame): boolean {
  let payload: unknown
  if (frame.kind === 'publish') payload = frame.request.payload
  if (frame.kind === 'call' && frame.method === 'commitLane') payload = frame.args[1]
  if (typeof payload !== 'string' && !(payload instanceof Uint8Array)) return false
  return payloadText({ payload }).includes('"from":"restart","n":15}')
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
    return c.json({ rejected: null })
  } catch (error) {
    return c.json({ rejected: String(error) })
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
  const namespace = exports.TelefuncDurableObject
  await namespace
    .get(namespace.idFromName('__telefunc_room__:x'))
    .telefuncDurableObjectCall('room', 'directoryGet', ['x'])
  return c.body(null, 204)
})

function authority(name: string) {
  const namespace = exports.TelefuncDurableObject
  return namespace.get(namespace.idFromName(name))
}

function keyAuthority(key: string) {
  return authority(`telefunc:broadcast:authority:${key}`)
}

app.get('/__restarted', async (c) => {
  const name = `order:${present(c.req.query('id'), 'an id')}`
  const room = authority(`__telefunc_room__:${name}`)
  return c.json({
    room: await room.telefuncDurableObjectCall('test:restarted', '', []),
    key: await keyAuthority(name).telefuncDurableObjectCall('test:restarted', '', []),
  })
})

app.all('/__reset-key', async (c) => {
  const key = present(c.req.query('key'), 'a key')
  const cut = c.req.query('cut')
  if (cut === 'during') await Broadcast.publish(key, 'in flight')
  else await keyAuthority(key).telefuncDurableObjectCall('test:cut', '', [])
  if (cut === 'before') await Broadcast.publish(key, 'missed')
  try {
    await keyAuthority(key).telefuncDurableObjectCall('test:reset', '', [])
  } catch {
    // Its reset fails the call.
  }
  if (cut === 'empty') await Broadcast.publish(key, 'meanwhile')
  return c.json(await keyAuthority(key).telefuncDurableObjectCall('test:restarted', '', []))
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
  const response = await tf.serve({ request: withTestRouting(c.req.raw) })
  if (response) return response
  await next()
})

export default { fetch: app.fetch } satisfies ExportedHandler<Env>
