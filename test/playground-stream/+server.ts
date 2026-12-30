import * as fs from 'node:fs'
import * as path from 'node:path'
import type { IncomingMessage, Server as HttpServer, ServerResponse } from 'node:http'
import { Hono } from 'hono'
import vike from '@vikejs/hono'
import { Cluster, type Redis } from 'ioredis'
import { installRedis } from '@telefunc/redis'
import { config, onBug, serve } from 'telefunc'
import { Telefunc } from 'telefunc/node'
import { Telefunc as TelefuncBun } from 'telefunc/bun'
import { Telefunc as TelefuncDeno } from 'telefunc/deno'
import { cleanupState } from './cleanup-state'
import { redis } from './redis'
import { installFailingBackend } from './failing-backend'
import { PING_INTERVAL_MS } from './laneEnv'
import { mountTestControl, onTelefuncRequest, controlNodeServer } from './testControl'
import { mountBackendControl } from './backendTestControl'
import { telefunctions as rxjsTelefunctions } from './pages/rxjs/client/telefunctions'

config.channel.pingInterval = PING_INTERVAL_MS
config.shield = true
if (process.env.MAX_PAYLOAD_SIZE) config.maxPayloadSize = Number(process.env.MAX_PAYLOAD_SIZE)
// A lane reaching a channel limit sets it low, e.g. `{"maxMemory":2097152}`.
if (process.env.CHANNEL_CONFIG) Object.assign(config.channel, JSON.parse(process.env.CHANNEL_CONFIG))

const INST = process.env.INSTANCE_ID ?? '?'

// Vike logs these and keeps the process, which Node's default would end.
process.on('unhandledRejection', (err) => {
  cleanupState[`unhandledRejection:${String(err)}`] = 'reported'
})

onBug((err) => {
  cleanupState[`bug:${err instanceof Error ? err.message : String(err)}`] = 'reported'
})

// The Redis nodes the instances share, for the test routes below.
let redisNodes = (): Redis[] => (redis ? [redis] : [])

if (process.env.POSTGRES_URL) {
  const { installPostgres } = await import('@telefunc/postgres')
  const { default: pg } = await import('pg')
  installPostgres(new pg.Pool({ connectionString: process.env.POSTGRES_URL }))
  console.log(`[INST=${INST}] Postgres backend installed`)
} else if (process.env.REDIS_CLUSTER_NODES) {
  const nodes = process.env.REDIS_CLUSTER_NODES.split(',').map((entry) => {
    const separator = entry.lastIndexOf(':')
    const host = entry.slice(0, separator)
    const port = Number(entry.slice(separator + 1))
    return { host, port }
  })
  const cluster = new Cluster(nodes)
  installRedis(cluster)
  redisNodes = () => cluster.nodes('master')
  console.log(`[INST=${INST}] Redis Cluster backend installed (${nodes.length} seeds)`)
} else if (redis) {
  installRedis(redis)
  console.log(`[INST=${INST}] Redis backend installed`)
} else {
  installFailingBackend()
}

// Translate Ctrl-C / docker-stop into a clean `process.exit(0)`. Without this, Node's
// default SIGINT/SIGTERM handlers tear the process down without flushing the V8 CPU
// profile written by `--cpu-prof`, leaving `profiles/` empty.
for (const sig of ['SIGINT', 'SIGTERM'] as const) {
  process.on(sig, () => process.exit(0))
}

// Loaded once `config.shield` is set: in development, a `.telefunc` file's shields are generated as Vite loads it.
const { onChannelCounted } = await import('./pages/channel/Channel.telefunc')
// What the `/channel` and `/rxjs/client` pages' `createClient()` clients call.
const telefunctions = { onChannelCounted, ...rxjsTelefunctions }
// `pnpm preview:bun` and `pnpm preview:deno` serve the same build through Telefunc's Bun and Deno adapters.
const tfBun = 'Bun' in globalThis ? new TelefuncBun({ telefunctions }) : undefined
const tfDeno = 'Deno' in globalThis ? new TelefuncDeno({ telefunctions }) : undefined
// On Bun and Deno, fetch() answers /_telefunc before the app's route.
const tf = tfBun || tfDeno ? undefined : new Telefunc({ telefunctions })
const app = new Hono()
// Vike's middlewares go before the app's routes, its handlers and pages after them.
vike(app)

// Bench toggle: when `TELEFUNC_NATIVE=1` the `/_telefunc` route feeds the raw
// Node `IncomingMessage` / `ServerResponse` into `tf.serve({ req, res })`,
// which skips webstreams on both directions. Default is the Web Request path
// (`tf.serve({ request })`) so the same playground exercises both setups
// without code edits — flip the env var between bench runs to A/B them.
const USE_NATIVE = process.env.TELEFUNC_NATIVE === '1'
// `TELEFUNC_NATIVE=readable` serves `/_telefunc` as the /serve page's Express example does: `serve({ readable: req })`.
const USE_READABLE = process.env.TELEFUNC_NATIVE === 'readable'
console.log(
  `[INST=${INST}] /_telefunc adapter: ${USE_NATIVE ? 'node-native (req/res)' : USE_READABLE ? 'serve({ readable: req })' : 'web request'}`,
)

mountTestControl(app)
mountBackendControl(app, { instance: INST, redisNodes: () => redisNodes() })

function testUserContext(request: Request) {
  const user = request.headers.get('x-test-user')
  return user === null ? undefined : { user }
}

app.all('/_telefunc', async (c) => {
  const tested = await onTelefuncRequest(c)
  if (tested instanceof Response) return tested
  if (tested) return (await tf!.serve({ request: tested })) ?? c.text('Not found', 404)
  if (USE_NATIVE || USE_READABLE) {
    // srvx attaches `runtime.node = { req, res }` to the Request it constructs
    // from each `IncomingMessage`. Reaching through `c.req.raw` to those Node
    // primitives lets `tf.serve({ req, res })` bypass webstreams on both
    // request body parsing and response writing.
    const { req, res } = (c.req.raw as RuntimeRequest).runtime!.node!
    if (USE_NATIVE) {
      if (req.headers['content-type'] === 'text/plain') req.setEncoding('utf8')
      if (await tf!.serve({ req, res })) return new Response(null)
      return c.text('Not found', 404)
    }
    const httpResponse = await serve({ url: req.url!, method: req.method!, readable: req, headers: req.headers })
    res.statusCode = httpResponse.statusCode
    for (const [name, value] of httpResponse.headers) res.setHeader(name, value)
    await httpResponse.pipe(res)
    return new Response(null)
  }
  const response = await tf!.serve({ request: c.req.raw, context: testUserContext(c.req.raw) })
  return response ?? c.text('Not found', 404)
})

// HTTPS via `certs/localhost.{pem,-key.pem}` next to the playground root (resolved
// from `process.cwd()` — start the server from `test/playground-stream/`). Generate:
//   mkcert -install && cd test/playground-stream && mkdir -p certs && cd certs && mkcert localhost
// Falls back to plain HTTP/1.1 otherwise. Docker compose sets `NO_HTTPS=1` because
// Caddy is the TLS terminator there and the certs are visible via the bind mount.
// srvx negotiates HTTP/2 vs HTTP/1.1 automatically via ALPN when `tls` is set.
const certDir = path.resolve(process.cwd(), 'certs')
const certPath = path.join(certDir, 'localhost.pem')
const keyPath = path.join(certDir, 'localhost-key.pem')
const httpsAvailable = !process.env.NO_HTTPS && fs.existsSync(certPath) && fs.existsSync(keyPath)
const tls = httpsAvailable ? { cert: certPath, key: keyPath } : undefined

type RuntimeRequest = Request & {
  runtime?: {
    node?: { req: IncomingMessage; res: ServerResponse }
    bun?: { server: Parameters<TelefuncBun['serve']>[0]['server'] }
    deno?: { info: Parameters<TelefuncDeno['serve']>[0]['info'] }
  }
}

async function fetch(request: RuntimeRequest): Promise<Response | undefined> {
  const { runtime } = request
  if (tfBun && runtime?.bun) {
    const response = await tfBun.serve({ request, server: runtime.bun.server, context: testUserContext(request) })
    // Telefunc's own WebSocket handshake (`?_telefunc=ws`) is answered by Bun, once upgraded; any other is the app's.
    const upgraded =
      request.headers.get('upgrade') === 'websocket' && new URL(request.url).searchParams.get('_telefunc') === 'ws'
    if (response || upgraded) return response
  }
  if (tfDeno && runtime?.deno) {
    const response = await tfDeno.serve({ request, info: runtime.deno.info, context: testUserContext(request) })
    if (response) return response
  }
  return app.fetch(request)
}

export default {
  fetch,
  prod: {
    port: Number(process.env.PORT) || (httpsAvailable ? 8443 : 3000),
    ...(tls ? { tls } : {}),
    // Bun.serve refuses a body over 128 MiB by default; the abort page uploads 150 MB.
    ...(tfBun ? { bun: { websocket: tfBun.websocket, maxRequestBodySize: 2 ** 30 } } : {}),
    onCreate(server: { node?: { server?: HttpServer } }) {
      // srvx wraps the raw `http.Server` as `{ node: { server } }`. Unwrap to
      // the underlying Node server so the WebSocket upgrade listener can be
      // installed directly on it. The HTTP request path goes through Hono
      // normally — the `/_telefunc` route reads `c.req.raw.runtime.node`
      // to reach the Node primitives when `TELEFUNC_NATIVE` is set.
      const httpServer = server?.node?.server
      if (!httpServer) return
      // Compose's servers behind Caddy: Node's 5 s idle timer destroyed sockets Caddy then wrote to, which is a 502.
      if (process.env.INSTANCE_ID) httpServer.keepAliveTimeout = 60_000
      controlNodeServer(httpServer)
      tf!.installWebSocket(httpServer)
    },
  },
}
