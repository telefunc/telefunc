export { runLane, fullSuite }
export type { Lane, LaneView }

import { page, test, expect, run, getServerUrl, autoRetry } from '@brillout/test-e2e'
import type { config } from 'telefunc'
import { navigate } from './e2e-utils'
import { runDocker } from './docker'
import type { ChannelTransport, StreamMode } from './laneEnv'
import { testCounter, testSessionEnd } from '../utils'
import { testFileUpload } from './pages/file-upload/e2e-test'
import { testFileDownload } from './pages/file-download/e2e-test'
import { testStreaming, testStreamingRequestContext } from './pages/streaming/e2e-test'
import { testAbort } from './pages/abort/e2e-test'
import { testClose } from './pages/close/e2e-test'
import { testChannel } from './pages/channel/e2e-test'
import { testFunction } from './pages/function/e2e-test'
import { testStreamToServer } from './pages/stream-to-server/e2e-test'
import { testLiveQuery } from './pages/live-query/e2e-test'
import { testRxjs } from './pages/rxjs/e2e-test'
import { testPublish, testPublishFailingBackend } from './pages/publish/e2e-test'
import { testRedisReconnect } from './pages/publish/redis-e2e-test'
import { testRefIdentity } from './pages/ref-identity/e2e-test'
import { testGc } from './pages/gc/e2e-test'
import { testUpgrade } from './pages/channel/upgrade-e2e-test'
import { testWire, testUploadAfterNetworkLoss, testUploadSessionEnd } from './pages/channel/wire-e2e-test'
import { testSlowLink } from './pages/channel/slow-link-e2e-test'
import { channelPageSessionEnd } from './pages/channel/session-end-e2e-test'
import { testUploadRefusal } from './pages/channel/upload-refusal-e2e-test'

/** One server setup: one test file declares one lane, and runs one server process. */
type Lane = {
  server: 'dev' | 'preview' | 'docker'
  /** Preview only. Default: `'node'`. */
  runtime?: 'node' | 'bun' | 'deno' | 'cloudflare'
  /** How `/_telefunc` is served on Node preview: `'web'` (`serve({ request })`), `'req-res'` (`serve({ req, res })`) or
   *  `'readable'` (`serve({ readable })`). Default: `'web'`. */
  adapter?: 'web' | 'req-res' | 'readable'
  /** The page's `config.stream.transport`. */
  stream: StreamMode
  /** The page's `config.channel.transports`: `['sse']`, `['ws']`, or `'upgrade'`, `['sse', 'ws']`. */
  channel: 'sse' | 'ws' | 'upgrade'
  /** The server's `config.channel` settings: they can't change once a channel exists, hence a lane of their own. */
  channelConfig?: Partial<typeof config.channel>
  /** Preview on Node only: the server uses the Redis of compose.redis.yaml's stack (`pnpm preview:redis`). */
  redisStack?: boolean
  /** Docker only: the compose stack, compose.yaml's by default. */
  compose?: 'redis-cluster'
  /** Node only: the server imports `telefunc/async_hooks`, so a telefunction's context reaches the callbacks it
   *  registers. */
  asyncContext?: boolean
  /** How much longer than test-e2e's default the server may take to serve, and each test to run. Default: 40 s outside
   *  Docker, where a test waits out a 60 s timeout (a room's acknowledgement timeout, the `reconnectTimeout` a closed
   *  tab gets on SSE, or a stream's pause lapsing); 0 under Docker. */
  additionalTimeout?: number
  /** Default: `[fullSuite]`. */
  suites?: ((lane: LaneView) => void)[]
}

type LaneView = Readonly<
  Lane & {
    isDev: boolean
    inDocker: boolean
    runtime: 'node' | 'bun' | 'deno' | 'cloudflare'
    transports: ChannelTransport[]
    /** The test can make the server drop the page's connections (`cutWire()`, `dropNextWebSocket()`, held SSE POSTs):
     *  Node preview. Dev serves `/_telefunc` from Vite's middleware, Bun.serve, Deno.serve and Cloudflare Workers hand a
     *  request no socket, and Docker's servers are behind Caddy. */
    canCutWire: boolean
    /** Redis carries broadcasts across servers: always under Docker, else when `REDIS_URL` is set, except on Cloudflare,
     *  where Durable Objects carry them. */
    redis: boolean
    /** Broadcasts stay in the server's memory: no Redis, and not on Cloudflare, where Durable Objects carry them. */
    inMemoryBroadcast: boolean
    /** The server learns at once that the page dropped an HTTP request it was answering. Not on Cloudflare's local
     *  runtime: miniflare puts an entry Worker of its own before the app's, and behind it the Durable Object that answers
     *  learns of the disconnect only when it next wakes, or not at all. */
    seesHttpDisconnect: boolean
    /** The server learns at once that the page cancelled a stream it returned: a channel says so in a message, HTTP
     *  needs `seesHttpDisconnect`. */
    seesStreamCancel: boolean
  }
>

function runLane(lane: Lane): void {
  const runtime = lane.runtime ?? 'node'
  const redis =
    lane.server === 'docker' || lane.redisStack === true || (runtime !== 'cloudflare' && Boolean(process.env.REDIS_URL))
  const view: LaneView = {
    ...lane,
    isDev: lane.server === 'dev',
    inDocker: lane.server === 'docker',
    runtime,
    transports: lane.channel === 'upgrade' ? ['sse', 'ws'] : [lane.channel],
    canCutWire: lane.server === 'preview' && runtime === 'node',
    redis,
    inMemoryBroadcast: !redis && runtime !== 'cloudflare',
    seesHttpDisconnect: runtime !== 'cloudflare',
    seesStreamCancel: lane.stream === 'channel' || runtime !== 'cloudflare',
  }
  // Every key is set or deleted: the lanes of a CI group run one after another in one process.
  const env = {
    PUBLIC_ENV__STREAM_TRANSPORT: view.stream,
    PUBLIC_ENV__CHANNEL_TRANSPORTS: JSON.stringify(view.transports),
    CHANNEL_CONFIG: view.channelConfig && JSON.stringify(view.channelConfig),
    TELEFUNC_NATIVE: view.adapter === 'req-res' ? '1' : view.adapter === 'readable' ? 'readable' : undefined,
    TEST_ASYNC_CONTEXT: view.asyncContext ? '1' : undefined,
    // Compose sets it in its containers.
    NO_HTTPS: view.inDocker ? undefined : 'true',
  }
  for (const [key, value] of Object.entries(env)) {
    if (value === undefined) delete process.env[key]
    else process.env[key] = value
  }

  if (view.inDocker) {
    const command = view.compose === 'redis-cluster' ? 'pnpm test:docker:redis-cluster' : 'pnpm test:docker'
    if (!runDocker({ command, additionalTimeout: view.additionalTimeout })) return
  } else {
    runServer(view)
  }
  for (const suite of view.suites ?? [fullSuite]) suite(view)
}

function runServer(lane: LaneView) {
  const preview = lane.redisStack ? 'pnpm preview:redis' : 'pnpm preview'
  const cmd = lane.isDev ? 'pnpm dev' : lane.runtime === 'node' ? preview : `pnpm preview:${lane.runtime}`
  run(cmd, {
    additionalTimeout: lane.additionalTimeout ?? 40_000,
    // `pnpm preview` runs srvx (prints `Listening on:`); `pnpm dev` is `vike dev` on vite
    // (prints `Local:` + `http://localhost:3000`). Neither matches test-e2e's default
    // "Server running at" / "Accepting connections at" matcher, so the framework times
    // out waiting for ready unless we accept these explicitly.
    serverIsReadyMessage: (log) =>
      log.includes('Listening on') ||
      log.includes('Server running at') ||
      (log.includes('Local:') && log.includes('http://localhost:3000')),
    tolerateError(log) {
      return (
        log.logText.includes('File arguments are being consumed out of order') ||
        // A test drops every connection to Redis, and an earlier test's room may read Redis in that moment.
        log.logText.includes("Telefunc's Redis backend can't reach Redis") ||
        log.logText.includes('multiple streaming values') ||
        log.logText.includes('the server responded with a status of 500') ||
        log.logText.includes('the server responded with a status of 422') ||
        log.logText.includes('[telefunc:channel-error]') ||
        log.logText.includes('Error: server-listener-bug') ||
        log.logText.includes('room-listener-bug') ||
        log.logText.includes('broadcast-listener-bug') ||
        log.logText.includes('A Telefunc onBug listener failed, and its error could not be logged') ||
        // The failing backend's failures, which the server reports (failing-backend.ts).
        log.logText.includes('failing-backend:') ||
        log.logText.includes('startup messages exceeded the channel memory limit') ||
        (log.logText.includes('Backend subscription closed:') && log.logText.includes('hiccup')) ||
        log.logText.includes('TypeError: Converting circular structure to JSON') ||
        // Bun's wording of the same error.
        log.logText.includes('TypeError: JSON.stringify cannot serialize cyclic structures') ||
        log.logText.includes('Unexpected generator error') ||
        // rxjs/e2e-test.ts's errors on purpose; never a page that left, which Telefunc doesn't log.
        ((log.logText.includes('[telefunc:rxjs]') || log.logText.includes('Unhandled rxjs error')) &&
          !log.logText.includes('its page left')) ||
        log.logText.includes('Shield Validation Error') ||
        // Transitions between tests close the previous page's channels; the server-side
        // Subject/Observable wire waits for a reconnect within the grace period and logs this
        // if the browser has already navigated away.
        log.logText.includes('Channel timed out: client did not reconnect') ||
        log.logText.includes('The user aborted a request') ||
        log.logText.includes('Telefunc call cancelled') ||
        log.logText.includes('ERR_INTERNET_DISCONNECTED') ||
        log.logText.includes('ERR_ALPN_NEGOTIATION_FAILED') ||
        // A test dropped an SSE stream's connection (wire-sockets.ts).
        log.logText.includes('ERR_INCOMPLETE_CHUNKED_ENCODING') ||
        // workerd's log of a connection that closed while it wrote to it, as a page that left its SSE stream's does:
        // `Broken pipe` or, when the peer reset it, `Connection reset by peer`.
        (lane.runtime === 'cloudflare' &&
          log.logText.includes('kj/async-io-unix.c++') &&
          log.logText.includes('disconnected: ::write(fd, buffer.begin(), buffer.size()): ') &&
          (log.logText.includes('Broken pipe') || log.logText.includes('Connection reset by peer'))) ||
        log.logText.includes('Failed to load resource: the server responded with a status of 403') ||
        // upgrade-e2e-test.ts's upgrade from another site's page.
        log.logText.includes('A WebSocket upgrade from https://another-site.example was refused') ||
        // upgrade-e2e-test.ts's upgrades with forged or odd Origin headers.
        log.logText.includes('A WebSocket upgrade from a page whose Origin header names no origin was refused') ||
        /A WebSocket upgrade from https:\/\/forged-\d+\.example was refused/.test(log.logText) ||
        log.logText.includes('WebSocket upgrades from more than 20 origins were refused') ||
        // A test's page change ends its SSE wire, and the server refuses a POST still in flight for it.
        log.logText.includes('Failed to load resource: the server responded with a status of 400') ||
        (log.logText.includes('WebSocket connection to') && log.logText.includes('failed')) ||
        // function/e2e-test.ts's `GET //` with Upgrade, on Node: Vike 0.4.259 logs a bug of its own for it (vikejs/vike#3357, fixed in Vike 0.4.260).
        (lane.runtime === 'node' &&
          log.logSource === 'stderr' &&
          log.logText.includes('[Bug] You stumbled upon a Vike bug') &&
          log.logText.includes('at logHttpResponse')) ||
        // channel/e2e-test.ts's corrupted ACK_RES test triggers an intentional pageerror; Vite dev forwards it to stderr when HMR connects in time.
        (lane.isDev &&
          log.logSource === 'stderr' &&
          log.logText.includes('[vite][Unhandled error] SyntaxError:') &&
          log.logText.includes('ClientChannel.onPeerAckRes')) ||
        // Rolldown warns on Emscripten's direct `eval` inside @electric-sql/pglite when bundling the Cloudflare Worker.
        (lane.runtime === 'cloudflare' &&
          log.logSource === 'stderr' &&
          log.logText.includes('[EVAL]') &&
          log.logText.includes('@electric-sql/pglite'))
      )
    },
  })
}

/** Every suite its server runs. */
function fullSuite(lane: LaneView) {
  const { inDocker } = lane

  test('home page', async () => {
    if (inDocker) {
      await navigate(`${getServerUrl()}/`, { waitUntil: 'load' })
      await autoRetry(
        async () => {
          expect(await page.textContent('h1')).toBe('Welcome')
        },
        { timeout: 10_000 },
      )
      return
    }
    await navigate(`${getServerUrl()}/`)
    await autoRetry(async () => {
      expect(await page.textContent('h1')).toBe('Welcome')
    })
  })

  test('counter', async () => {
    await testCounter()
  })

  testFileUpload(lane)

  testFileDownload(lane)

  testStreaming(lane)
  if (!inDocker) testStreamingRequestContext()

  testAbort(lane)

  testClose(lane)

  testChannel(lane)

  if (!inDocker) {
    testWire(lane)

    testSlowLink(lane)

    if (lane.channel === 'ws') testSessionEnd(channelPageSessionEnd)

    // Commits exactly once where the page upgrades from SSE to a WebSocket, and never where it stays on SSE: the
    // SSE-only lanes are the control.
    testUpgrade(lane)
  }

  testFunction(lane)

  testStreamToServer(lane)

  testLiveQuery()

  testRxjs(lane)

  testPublish(lane)
  if (lane.redis) testRedisReconnect()
  // The server's failing backend is the in-memory one (failing-backend.ts).
  if (lane.inMemoryBroadcast) testPublishFailingBackend()

  testRefIdentity()

  testGc(lane)

  if (inDocker && lane.channel === 'sse') {
    testUploadRefusal()
    testUploadSessionEnd()
    testUploadAfterNetworkLoss()
  }
  if (inDocker && lane.channel === 'ws') testSessionEnd(channelPageSessionEnd)
}
