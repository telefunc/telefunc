// The server's routes for the e2e tests (control.ts calls them): what the server recorded, its memory, and the faults a
// test makes on the page's connections.
export { mountTestControl, onTelefuncRequest, controlNodeServer }

import type { IncomingMessage, Server as HttpServer } from 'node:http'
import type { Context, Hono } from 'hono'
import { resetCleanupState, getCleanupStateSnapshot } from './cleanup-state'
import { trackWireSocket, untrackWireSocket, cutWireSockets } from './wire-sockets'
import { runServerAction } from './server-actions'
import { StallClock } from './stalls'
import { gcTracked } from './gc-tracked'

type TestControl = {
  /** The slow-link cards' clock of this process's stalls (stalls.ts), one at a time. */
  stallClock: StallClock | null
  // 'hold-stream': the next POST that opens an SSE wire gets its answer, and its first batch, which rides on it, is held.
  // 'hold-open': the next POST that opens an SSE wire is held whole.
  // 'hold': the next batch POST, but not one of the page's pings, which come every 1.5 s or so whatever the page does.
  // 'refuse': the next batch POST.
  nextSsePost: 'hold' | 'refuse' | 'hold-stream' | 'hold-open' | null
  // 'drop': the server drops the page's next WebSocket upgrade before it opens. 'swallow': it opens it, and nothing it
  // writes on it reaches the page.
  nextWebSocket: 'drop' | 'swallow' | null
  /** The Node server, for a test that closes all its connections. */
  nodeServer: HttpServer | undefined
  heldSsePosts: (() => void)[]
  /** This process's, which tells a test the server it reached from those behind Docker's load balancer. Drawn at its
   *  first use: Cloudflare refuses random values in a module's global scope. */
  serverId: string | null
}
const control = ((globalThis as Record<symbol, unknown>)[Symbol.for('playground-stream:testControl')] ??= {
  stallClock: null,
  nextSsePost: null,
  nextWebSocket: null,
  nodeServer: undefined,
  heldSsePosts: [],
  serverId: null,
} satisfies TestControl) as TestControl

/** `gcRegistryOwner`: on Cloudflare, the Durable Object whose GcRegistry the calls use. */
function mountTestControl(app: Hono, gcRegistryOwner?: object) {
  app.get('/api/cleanup-state', async (c) => c.json(await getCleanupStateSnapshot()))
  app.post('/api/cleanup-state/reset', async (c) => {
    await resetCleanupState()
    return c.json({ ok: true })
  })

  // Forces server-side GC so tests can deterministically exercise GC-driven cleanup (e.g. a
  // dropped passed-callback's stub being reclaimed → its channel closing → context.onClose firing).
  // Requires the server to run with `--expose-gc` (see this playground's dev/preview scripts). On Cloudflare, whose
  // workerd has no `gc()`, the test process collects (workerd-inspector.ts), then reads `/api/gc/tracked`.
  app.post('/api/gc', async (c) => {
    // Bun has no --expose-gc: it collects with Bun.gc(true).
    const { gc: exposedGc, Bun: bun } = globalThis as { gc?: () => void; Bun?: { gc(force: boolean): void } }
    const gc = exposedGc ?? (bun && (() => bun.gc(true)))
    if (!gc) return c.json({ ok: false, reason: 'gc not exposed (run node with --expose-gc)' }, 500)
    for (let i = 0; i < 5; i++) {
      gc()
      await new Promise((resolve) => setTimeout(resolve, 20))
    }
    return c.json(gcTrackedAnswer(gcRegistryOwner))
  })
  app.get('/api/gc/tracked', (c) => c.json(gcTrackedAnswer(gcRegistryOwner)))
  app.get('/api/memory', (c) => {
    const { heapUsed, arrayBuffers } = process.memoryUsage()
    return c.json({ heapUsed, arrayBuffers })
  })

  app.post('/api/stalls/start', (c) => {
    control.stallClock?.stop()
    control.stallClock = new StallClock('server', Number(c.req.query('minMs')))
    control.stallClock.start()
    return c.json({ ok: true })
  })
  app.post('/api/stalls/stop', (c) => {
    const stalls = control.stallClock?.stop() ?? []
    control.stallClock = null
    return c.json(stalls)
  })

  app.post('/api/server-action', (c) => {
    const key = c.req.query('key') ?? ''
    return runServerAction(key) ? c.json({ ok: true }) : c.json({ ok: false, reason: `no action ${key}` }, 404)
  })

  // Lets an e2e test drop the page's connections, or hold or refuse its next SSE POST.
  app.post('/api/wire/cut', (c) => c.json({ cut: cutWireSockets() }))
  app.post('/api/wire/next-websocket', (c) => {
    const action = c.req.query('action')
    if (action !== 'drop' && action !== 'swallow')
      return c.json({ ok: false, reason: 'action is drop or swallow' }, 400)
    control.nextWebSocket = action
    return c.json({ ok: true })
  })
  // As a shutdown does. After this answer went out, since it closes the connection carrying it too.
  app.post('/api/server/close-all-connections', (c) => {
    const server = control.nodeServer
    if (!server) return c.json({ ok: false, reason: 'not on Node' }, 404)
    setTimeout(() => server.closeAllConnections(), 100)
    return c.json({ ok: true })
  })
  app.post('/api/wire/next-sse-post', (c) => {
    const action = c.req.query('action')
    if (action !== 'hold' && action !== 'refuse' && action !== 'hold-stream' && action !== 'hold-open') {
      return c.json({ ok: false, reason: 'action is hold, refuse, hold-stream or hold-open' }, 400)
    }
    control.nextSsePost = action
    return c.json({ ok: true })
  })
  app.get('/api/wire/held', (c) => c.json({ held: control.heldSsePosts.length }))
  app.post('/api/wire/release', (c) => {
    const released = control.heldSsePosts.length
    for (const release of control.heldSsePosts.splice(0)) release()
    return c.json({ released })
  })
}

function gcTrackedAnswer(gcRegistryOwner: object | undefined) {
  return { ok: true, tracked: gcTracked(gcRegistryOwner), serverId: (control.serverId ??= crypto.randomUUID()) }
}

/** Whether a batch is one PING frame: its u32 length, then a frame of 7 bytes that starts with the tag 1. */
function isPing(batch: Uint8Array): boolean {
  return batch.byteLength === 11 && batch[4] === 1
}

/** Tracks the connection of the page's SSE wire, and holds or refuses the SSE POST a test asked for: then returns its
 *  answer, or the request to hand to Telefunc once it is let through. */
async function onTelefuncRequest(c: Context): Promise<Response | Request | null> {
  const isSse = c.req.query('_telefunc') === 'sse'
  const node = (c.req.raw as { runtime?: { node?: { req: IncomingMessage } } }).runtime?.node
  if (node) {
    if (isSse) trackWireSocket(node.req.socket)
    else untrackWireSocket(node.req.socket)
  }
  const { nextSsePost } = control
  // A batch POST has a length; the long-lived upload streams without one.
  if (!isSse || !nextSsePost || !c.req.header('content-length')) return null
  // Parses Telefunc's SSE POST envelope: a 4-byte metadata length, then the metadata as JSON.
  const body = new Uint8Array(await c.req.arrayBuffer())
  const metadataLength = new DataView(body.buffer).getUint32(0)
  const metadata = JSON.parse(new TextDecoder().decode(body.subarray(4, 4 + metadataLength)))
  const opens = nextSsePost === 'hold-stream' || nextSsePost === 'hold-open'
  const passesPing = nextSsePost === 'hold' && isPing(body.subarray(4 + metadataLength))
  let action: TestControl['nextSsePost'] = null
  if (!passesPing && opens === Boolean(metadata.streamResponse)) action = nextSsePost
  if (action) control.nextSsePost = null
  if (action === 'refuse') return c.text('', 400)
  if (action === 'hold' || action === 'hold-open')
    await new Promise<void>((resolve) => control.heldSsePosts.push(resolve))
  const held = action === 'hold-stream'
  const header = body.subarray(0, 4 + metadataLength)
  return new Request(c.req.url, {
    method: 'POST',
    headers: c.req.raw.headers,
    body: !held
      ? body
      : new ReadableStream<Uint8Array>({
          async start(controller) {
            controller.enqueue(header)
            await new Promise<void>((resolve) => control.heldSsePosts.push(resolve))
            controller.enqueue(body.subarray(header.byteLength))
            controller.close()
          },
        }),
    // @ts-ignore duplex is not yet in TypeScript's RequestInit
    duplex: 'half',
  })
}

/** Lets a test close all the Node server's connections, and drop or swallow the page's next WebSocket upgrade: before
 *  Telefunc's own upgrade listener, so a socket it destroys is one Telefunc's listener then leaves alone. */
function controlNodeServer(httpServer: HttpServer) {
  control.nodeServer = httpServer
  const isTelefunc = ({ url }: IncomingMessage) => url === '/_telefunc' || Boolean(url?.startsWith('/_telefunc?'))
  // The listener only watches Telefunc handshakes, so other Upgrade requests go to the HTTP request handler.
  Reflect.set(httpServer, 'shouldUpgradeCallback', isTelefunc)
  httpServer.on('upgrade', (req, socket) => {
    if (!isTelefunc(req)) return
    const action = control.nextWebSocket
    control.nextWebSocket = null
    if (action === 'drop') {
      socket.destroy()
      return
    }
    trackWireSocket(socket)
    // Nothing the server writes reaches the page, so its upgrade gets no answer, as behind a proxy that passes the
    // upgrade on and loses what the server answers.
    if (action === 'swallow') socket.write = () => true
  })
}
