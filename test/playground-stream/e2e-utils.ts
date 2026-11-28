export {
  resetCleanupState,
  getCleanupState,
  forceServerGc,
  serverHeapUsed,
  serverArrayBuffers,
  cutWire,
  dropNextWebSocket,
  holdNextWebSocket,
  closeAllConnections,
  runServerAction,
  failBackend,
  holdNextSsePost,
  holdNextSseWire,
  holdNextSseOpen,
  heldSsePosts,
  refuseNextSsePost,
  releaseHeldSsePosts,
  navigate,
  reconnectAtFullDelay,
  withPacedLink,
  expectServerError,
  getResult,
  sleep,
  restartProxy,
  stopProxy,
  startProxy,
  restartRedis,
  killInstance,
  startInstance,
  dropRedisConnections,
  getRedisChannels,
  getRedisKeys,
  snapshotRedis,
  rewindRedis,
  moveRedisSlot,
  retryOnNetworkChange,
  networkSettled,
  countConnections,
  serverRuntime,
  setServerRuntime,
  canCutWire,
  REDIS_TOOK_REFUSED_KEY,
  defined,
  withRoute,
}

import { page, getServerUrl, expectLog, autoRetry } from '@brillout/test-e2e'
import type { Page, Request, Response, WebSocket } from 'playwright-chromium'
import type { BackendFault } from './failing-backend'
import { execFile, execSync } from 'node:child_process'
import { dirname } from 'node:path'
import { promisify } from 'node:util'
import { fileURLToPath } from 'node:url'
import { startBlackHoleProxy, type BlackHoleProxy } from './black-hole-proxy'
import { fieldOf, listOf, numberAt, textAt, textListOf } from '../checked'

const playgroundDir = dirname(fileURLToPath(import.meta.url))
const execFileAsync = promisify(execFile)

/**
 * Force-severs every browser-to-origin connection by restarting the Caddy container.
 * Used by reconnect tests where browser offline mode is insufficient — Chromium's
 * `setOffline(true)` doesn't kill in-flight chunked POSTs (long-lived `streamRequest`
 * survives), so the only reliable way to test reconnect on those wires is to terminate
 * Caddy at the TCP layer.
 */
async function restartProxy() {
  await composeProxy('restart')
}

/** Like `restartProxy` but split — stop indefinitely, then `startProxy` brings it back.
 *  Use when the test needs to perform actions while disconnected (queued sends, clicks). */
async function stopProxy() {
  await composeProxy('stop')
}

async function startProxy() {
  await composeProxy('start')
}

/** Without blocking the test: a page event or a timer armed before it is handled while Docker works, which may take
 *  longer than the timer. */
async function composeProxy(command: 'restart' | 'stop' | 'start') {
  await execFileAsync('docker', ['compose', command, 'proxy'], { cwd: playgroundDir })
}

/** Restarts the stack's Redis, which keeps no data across a restart. */
function restartRedis() {
  execSync('docker compose restart redis', { cwd: playgroundDir, stdio: 'pipe' })
}

/** Kills a server instance at once, as a crash does: it leaves nothing behind cleanly. */
function killInstance(instance: 'a' | 'b' | 'c' | 'd') {
  execSync(`docker compose kill playground-${instance}`, { cwd: playgroundDir, stdio: 'pipe' })
}

function startInstance(instance: 'a' | 'b' | 'c' | 'd') {
  execSync(`docker compose start playground-${instance}`, { cwd: playgroundDir, stdio: 'pipe' })
}

/** Drops every connection to the stack's Redis, as a failover or a network cut does. */
async function dropRedisConnections() {
  const resp = await fetch(`${getServerUrl()}/api/redis/drop-connections`, { method: 'POST' })
  const dropped = numberAt(await resp.json(), 'dropped')
  if (dropped === 0) throw new Error('dropRedisConnections() found no connection to drop')
}

/** The Pub/Sub channels some connection to the stack's Redis subscribes to, matching a glob pattern. */
async function getRedisChannels(pattern: string): Promise<string[]> {
  const resp = await fetch(`${getServerUrl()}/api/redis/channels?pattern=${encodeURIComponent(pattern)}`)
  return textListOf(fieldOf(await resp.json(), 'channels'))
}

/** The keys in the stack's Redis matching a glob pattern, each with its time to live in ms (-1: none). */
async function getRedisKeys(pattern: string): Promise<{ key: string; ttl: number }[]> {
  const resp = await fetch(`${getServerUrl()}/api/redis/keys?pattern=${encodeURIComponent(pattern)}`)
  return listOf(fieldOf(await resp.json(), 'keys')).map((entry) => ({
    key: textAt(entry, 'key'),
    ttl: numberAt(entry, 'ttl'),
  }))
}

type RedisSnapshot = unknown

async function snapshotRedis(): Promise<RedisSnapshot> {
  const resp = await fetch(`${getServerUrl()}/api/redis/snapshot`)
  return fieldOf(await resp.json(), 'snapshot')
}

/** Rewinds the stack's Redis to a snapshot and drops every connection, as a failover onto a replica that missed the
 *  writes since does. */
async function rewindRedis(snapshot: RedisSnapshot) {
  const resp = await fetch(`${getServerUrl()}/api/redis/restore`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ snapshot }),
  })
  if (!resp.ok) throw new Error(`rewindRedis() failed: ${await resp.text()}`)
  await dropRedisConnections()
}

/** Redis Cluster: moves the slot of `key` to another master one key at a time, as a reshard does. */
async function moveRedisSlot(key: string) {
  const resp = await fetch(`${getServerUrl()}/api/redis/move-slot?key=${encodeURIComponent(key)}`, { method: 'POST' })
  if (!resp.ok) throw new Error(`moveRedisSlot() failed: ${await resp.text()}`)
  return { moved: numberAt(await resp.json(), 'moved') }
}

/**
 * Waits, at most `NETWORK_SETTLE_MAX_MS`, until no IPv6 address on the host is tentative. A new interface's address stays
 * tentative for a second or two after its container is up, and Chromium then treats it settling as a network change and
 * fails what is in flight with `ERR_NETWORK_CHANGED`. Without `ip`, as on macOS, whose browser doesn't see Docker's
 * interfaces, there is nothing to wait for.
 */
async function networkSettled() {
  const deadline = Date.now() + NETWORK_SETTLE_MAX_MS
  while (Date.now() < deadline && execSync('ip -6 addr show tentative 2>/dev/null || true').length > 0) {
    await sleep(NETWORK_SETTLE_POLL_MS)
  }
}
const NETWORK_SETTLE_MAX_MS = 10_000
const NETWORK_SETTLE_POLL_MS = 50

type ServerRuntime = 'node' | 'bun' | 'deno'
let runtime: ServerRuntime = 'node'

/** The runtime serving the playground, as `runPlayground()` set it. */
function serverRuntime(): ServerRuntime {
  return runtime
}

function setServerRuntime(serving: ServerRuntime) {
  runtime = serving
}

/** Whether `cutWire()` can drop the page's connections: it destroys the Node sockets the server tracked, and Bun.serve and Deno.serve hand a request no socket. */
function canCutWire(): boolean {
  return runtime === 'node'
}

const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms))

/** Fails a card of a subscription Redis should refuse (`refuseChannels()`) where Redis took it instead. */
const REDIS_TOOK_REFUSED_KEY =
  "Redis took a subscription its channel permissions should refuse: check the ACL pattern in pages/publish/refuseChannels.ts against the channel names Telefunc's Redis transport subscribes to"

async function resetCleanupState() {
  await fetch(`${getServerUrl()}/api/cleanup-state/reset`, { method: 'POST' })
}

async function getCleanupState(): Promise<Record<string, string>> {
  const resp = await fetch(`${getServerUrl()}/api/cleanup-state`)
  return resp.json()
}

/** Forces a full GC on the server (via `/api/gc`) so GC-driven cleanup is deterministic in tests. The page sends it, so
 *  behind the docker lanes' load balancer its sticky cookie picks the page's server. */
async function forceServerGc() {
  const resp = await fetchFromPage(`${getServerUrl()}/api/gc`, 'POST')
  // Fail loudly on `gc not exposed` (server missing `--expose-gc`): silently ignoring it
  // degrades GC tests into waiting for natural GC, which times out with a misleading assertion.
  if (!resp.ok) throw new Error(`forceServerGc() failed: ${resp.text}`)
}

/** The page's server's `heapUsed`, in bytes. */
async function serverHeapUsed(): Promise<number> {
  const resp = await fetchFromPage(`${getServerUrl()}/api/heap-used`, 'GET')
  return (JSON.parse(resp.text) as { heapUsed: number }).heapUsed
}

/** The server's `arrayBuffers` after a GC, in bytes, asked for from here, as the page's link may be what's being tested. */
async function serverArrayBuffers(): Promise<number> {
  await fetch(`${getServerUrl()}/api/gc`, { method: 'POST' })
  const resp = await fetch(`${getServerUrl()}/api/array-buffers`)
  const answer: unknown = await resp.json()
  if (
    !(
      typeof answer === 'object' &&
      answer !== null &&
      'arrayBuffers' in answer &&
      typeof answer.arrayBuffers === 'number'
    )
  )
    throw new Error('Expected `{ arrayBuffers }`')
  return answer.arrayBuffers
}

function fetchFromPage(url: string, method: 'GET' | 'POST'): Promise<{ ok: boolean; text: string }> {
  return page.evaluate(
    async ({ url, method }) => {
      const resp = await fetch(url, { method })
      return { ok: resp.ok, text: await resp.text() }
    },
    { url, method },
  )
}

/** Runs what a telefunction left under `key` with `onServerAction()` (server-actions.ts), also while the page is offline. */
async function runServerAction(key: string) {
  const resp = await fetch(`${getServerUrl()}/api/server-action?key=${encodeURIComponent(key)}`, { method: 'POST' })
  if (!resp.ok) throw new Error(`runServerAction() failed: ${await resp.text()}`)
}

/** The server's store fails the call, or drops the message, `fault` names (failing-backend.ts). */
async function failBackend(fault: BackendFault) {
  const resp = await fetch(`${getServerUrl()}/api/backend/fault`, { method: 'POST', body: JSON.stringify(fault) })
  if (!resp.ok) throw new Error(`failBackend() failed: ${await resp.text()}`)
}

/** Drops the page's WebSocket and SSE connections at the server, as a failing network would. */
async function cutWire() {
  const resp = await fetch(`${getServerUrl()}/api/wire/cut`, { method: 'POST' })
  const { cut } = (await resp.json()) as { cut: number }
  if (cut === 0) throw new Error('cutWire() found no connection to cut')
}

/** The server drops the page's next WebSocket before it opens, as a brief network drop would. */
async function dropNextWebSocket() {
  await fetch(`${getServerUrl()}/api/wire/next-websocket?action=drop`, { method: 'POST' })
}

/** The page's next WebSocket upgrade gets no answer, as behind a proxy that black-holes WebSockets. */
async function holdNextWebSocket() {
  await fetch(`${getServerUrl()}/api/wire/next-websocket?action=hold`, { method: 'POST' })
}

/** The server closes all its connections, as a shutdown does. */
async function closeAllConnections() {
  const resp = await fetch(`${getServerUrl()}/api/server/close-all-connections`, { method: 'POST' })
  if (!resp.ok) throw new Error(`closeAllConnections() failed: ${await resp.text()}`)
}

/** The server hands the page's next SSE batch POST to Telefunc only at `releaseHeldSsePosts()`, and answers it then. */
async function holdNextSsePost() {
  await fetch(`${getServerUrl()}/api/wire/next-sse-post?action=hold`, { method: 'POST' })
}

/** The POST that opens the page's next SSE wire is answered, and its first batch reaches Telefunc only at `releaseHeldSsePosts()`. */
async function holdNextSseWire() {
  await fetch(`${getServerUrl()}/api/wire/next-sse-post?action=hold-stream`, { method: 'POST' })
}

/** The server hands the POST that opens the page's next SSE wire to Telefunc only at `releaseHeldSsePosts()`. */
async function holdNextSseOpen() {
  await fetch(`${getServerUrl()}/api/wire/next-sse-post?action=hold-open`, { method: 'POST' })
}

/** How many SSE POSTs the server holds. */
async function heldSsePosts(): Promise<number> {
  const resp = await fetch(`${getServerUrl()}/api/wire/held`)
  return ((await resp.json()) as { held: number }).held
}

/** The server answers the page's next SSE batch POST with 400, as it does for a wire it closed. */
async function refuseNextSsePost() {
  await fetch(`${getServerUrl()}/api/wire/next-sse-post?action=refuse`, { method: 'POST' })
}

/** The server reads and answers the SSE POSTs it held; returns how many. */
async function releaseHeldSsePosts(): Promise<number> {
  const resp = await fetch(`${getServerUrl()}/api/wire/release`, { method: 'POST' })
  const { released } = (await resp.json()) as { released: number }
  return released
}

/** The server logged `error` (text it contains, or a pattern over lines in a row), by now or soon. Its output may reach
 *  the test after the page saw the outcome. Outside Docker it is searched in each write to the server's stderr, one per
 *  logged error. Under Docker the test gets compose's stdout in chunks that may cut a line or an error, so it is
 *  searched in each playground container's output as Docker keeps it. */
async function expectServerError(error: string | RegExp, inDocker: boolean): Promise<void> {
  if (!inDocker) return autoRetry(() => expectLog(error, { filter: (log) => log.logSource === 'stderr' }))
  const logged = (output: string) => (typeof error === 'string' ? output.includes(error) : error.test(output))
  // Not `autoRetry()`: it counts its timeout in tries of 100 ms, and each look here runs `docker compose`.
  const giveUp = Date.now() + 30_000
  while (!playgroundOutputs().some(logged)) {
    if (Date.now() > giveUp) throw new Error(`No playground container logged ${String(error)}`)
    await sleep(500)
  }
}

/** Each playground container's output, stdout and stderr, its lines whole and each stream's in order. */
function playgroundOutputs(): string[] {
  // A whole run's output may pass `execSync`'s 1 MiB default.
  const docker = (args: string) =>
    execSync(`docker compose ${args}`, { cwd: playgroundDir, encoding: 'utf8', maxBuffer: 64 << 20 })
  return docker('config --services')
    .split('\n')
    .filter((service) => service.startsWith('playground-'))
    .map((service) => docker(`logs --no-color --no-log-prefix ${service}`))
}

/**
 * Loads a page and waits for it to hydrate — resiliently, because the Docker suite runs the browser
 * against a Caddy container over the Docker bridge.
 *
 * When the bridge interface state shifts — right after the containers come up, and right after a
 * reconnect test restarts the proxy (`restartProxy`/`startProxy`) — Chromium's `NetworkChangeNotifier`
 * aborts whatever request is in flight with a transient `ERR_*` (see `isTransientNetworkError`). That
 * can kill the navigation outright, or drop an asset fetch so the page never hydrates. Re-navigating
 * recovers from both, so retry the navigate-and-hydrate as a unit before giving up.
 *
 * This is the navigation half of the suite's Docker-resilience story; the channel handshake half lives
 * in `openChannel()` (pages/channel/Channel.tsx), which retries the telefunc call the same aborts can
 * kill. Steady-state message delivery needs no such retry — telefunc's own reconnect/replay covers it.
 *
 * `target` defaults to the shared `page`; pass another page to load a second tab/context resiliently.
 */
/** The page's reconnects wait the whole of each delay their random part is drawn from, 500 ms the first, until it
 *  navigates: a card that publishes while the page is away keeps it away that long, whatever the draw. */
async function reconnectAtFullDelay() {
  await page.evaluate(() => {
    Math.random = () => 1 - Number.EPSILON
  })
}

async function navigate(url: string, options?: Parameters<typeof page.goto>[1], target: typeof page = page) {
  for (let attempt = 1; attempt <= NAVIGATE_ATTEMPTS; attempt++) {
    const lastAttempt = attempt === NAVIGATE_ATTEMPTS
    try {
      await target.goto(url, options)
    } catch (err) {
      // A transient bridge error aborted the navigation itself; re-navigate. Surface anything else.
      if (lastAttempt || !isTransientNetworkError(err)) throw err
      await sleep(NAVIGATE_RETRY_DELAY)
      continue
    }
    try {
      await target.locator('#hydrated').waitFor({ state: 'attached', timeout: HYDRATION_TIMEOUT })
      return
    } catch (err) {
      // Navigated, but an asset fetch was dropped on the bridge shift so the page never hydrated.
      // Re-navigate to refetch the missing chunks; the pause lets the interface shift settle first.
      if (lastAttempt) throw err
      await sleep(NAVIGATE_RETRY_DELAY)
    }
  }
}
const NAVIGATE_ATTEMPTS = 4
const HYDRATION_TIMEOUT = 5_000
const NAVIGATE_RETRY_DELAY = 500

/**
 * Runs `attempt` again, as `navigate()` does a navigation, if the runner's network changes under one of the page's
 * requests. Docker's last interfaces settle about two seconds after the stack starts, and Chromium then fails what is in
 * flight with `ERR_NETWORK_CHANGED`, so a page call made at that moment never answers. `attempt` stops waiting for its
 * answer once `cut()` is true.
 */
async function retryOnNetworkChange(attempt: (cut: () => boolean) => Promise<void>) {
  for (let left = NAVIGATE_ATTEMPTS; left > 0; left--) {
    let cut = false
    const onFailed = (request: Request) => {
      if (request.failure()?.errorText === 'net::ERR_NETWORK_CHANGED') cut = true
    }
    page.on('requestfailed', onFailed)
    try {
      await attempt(() => cut)
    } finally {
      page.off('requestfailed', onFailed)
    }
    if (!cut) return
    await sleep(NAVIGATE_RETRY_DELAY)
  }
  throw new Error(`The network changed under each of ${NAVIGATE_ATTEMPTS} attempts`)
}

/** Loads the channel page through a proxy that paces its connections as `link`, then runs `run`. */
async function withPacedLink<T>(link: Parameters<BlackHoleProxy['pace']>[0], run: () => Promise<T>): Promise<T> {
  const proxy = await startBlackHoleProxy(getServerUrl())
  try {
    await navigate(`${proxy.url}/channel`)
    proxy.pace(link)
    return await run()
  } finally {
    // The page leaves before the proxy closes, which would cut its connections.
    try {
      await page.goto('about:blank')
    } finally {
      await proxy.close()
    }
  }
}

// Transient errors Chromium-in-Docker surfaces when the bridge interface state shifts. Mirrors
// the connection-family errors `.testRun-docker.ts`'s `tolerateError()` already allows in logs.
const transientNetworkErrors = [
  'ERR_NETWORK_CHANGED',
  'ERR_CONNECTION_CLOSED',
  'ERR_CONNECTION_RESET',
  'ERR_CONNECTION_REFUSED',
  'ERR_INTERNET_DISCONNECTED',
  'ERR_SSL_PROTOCOL_ERROR',
  // Chromium aborts a navigation that starts just after a test's setOffline(false).
  'ERR_ABORTED',
]
function isTransientNetworkError(err: unknown): boolean {
  const message = err instanceof Error ? err.message : String(err)
  // When a transient network error aborts an in-flight navigation, Chromium bounces to its internal
  // error page and Playwright reports the original navigation as "interrupted by another navigation
  // to chrome-error://chromewebdata/" — without surfacing the underlying ERR_* code. Treat that
  // bounce as transient too, so the navigation still gets retried.
  if (message.includes('chrome-error://chromewebdata')) return true
  return transientNetworkErrors.some((code) => message.includes(code))
}

/** `value`, once the page has shown it: `what` says what it is. */
function defined<T>(value: T | null | undefined, what: string): T {
  if (value === null || value === undefined) throw new Error(`Expected ${what}`)
  return value
}

/** Answers the page's requests matching `match` with `handler` while `run` runs. Routes on the underlying Playwright
 *  page rather than `@brillout/test-e2e`'s `page` Proxy, whose `unroute()` leaves the route installed. */
async function withRoute(
  match: Parameters<Page['route']>[0],
  handler: Parameters<Page['route']>[1],
  run: () => Promise<void>,
): Promise<void> {
  const routed = page.mainFrame().page()
  await routed.route(match, handler)
  try {
    await run()
  } finally {
    await routed.unroute(match, handler)
  }
}

async function getResult<T = any>(selector: string): Promise<T> {
  return JSON.parse((await page.textContent(selector))!)
}

/** Counts the WebSockets and SSE streams the page opens to Telefunc from now until `stop()`. */
function countConnections() {
  let opened = 0
  const onWebSocket = (ws: WebSocket) => {
    if (ws.url().includes('/_telefunc')) opened++
  }
  const onResponse = (response: Response) => {
    if (response.headers()['content-type']?.startsWith('text/event-stream')) opened++
  }
  page.on('websocket', onWebSocket)
  page.on('response', onResponse)
  return {
    stop() {
      page.off('websocket', onWebSocket)
      page.off('response', onResponse)
      return opened
    },
  }
}
