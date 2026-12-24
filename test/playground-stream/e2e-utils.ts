export {
  navigate,
  reconnectAtFullDelay,
  withPacedLink,
  retryOnNetworkChange,
  expectServerError,
  getResult,
  countConnections,
  REDIS_TOOK_REFUSED_KEY,
  defined,
  withRoute,
  goAwayForGood,
  holdTelefuncFin,
}

import { page, getServerUrl, expectLog, sleep, autoRetry } from '@brillout/test-e2e'
import type { Page, Request, Response, WebSocket } from 'playwright-chromium'
import { execSync } from 'node:child_process'
import { dirname } from 'node:path'
import { fileURLToPath } from 'node:url'
import { startFaultyLink, type FaultyLink } from './faulty-link'
import { cutWire } from './control'

const playgroundDir = dirname(fileURLToPath(import.meta.url))

declare global {
  interface Window {
    /** `holdTelefuncFin()`'s: the page's old wire's FIN reached it and is held, and what releases it. */
    holdsTelefuncFin?: boolean
    telefuncFinHeld?: () => void
    releaseTelefuncFin?: () => void
  }
}

/** Fails a card of a subscription Redis should refuse (`refuseChannels()`) where Redis took it instead. */
const REDIS_TOOK_REFUSED_KEY =
  "Redis took a subscription its channel permissions should refuse: check the ACL pattern in pages/publish/refuseChannels.ts against the channel names Telefunc's Redis transport subscribes to"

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

/** The page's reconnects wait the whole of each delay their random part is drawn from, 500 ms the first, until it
 *  navigates: a card that publishes while the page is away keeps it away that long, whatever the draw. */
async function reconnectAtFullDelay() {
  await page.evaluate(() => {
    Math.random = () => 1 - Number.EPSILON
  })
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
 * in `openChannel()` (pages/channel/openChannel.ts), which retries the telefunc call the same aborts can
 * kill. Steady-state message delivery needs no such retry — telefunc's own reconnect/replay covers it.
 *
 * `target` defaults to the shared `page`; pass another page to load a second tab/context resiliently.
 */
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
async function withPacedLink<T>(link: Parameters<FaultyLink['pace']>[0], run: () => Promise<T>): Promise<T> {
  const proxy = await startFaultyLink(getServerUrl())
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
// the connection-family errors `docker.ts`'s `tolerateError()` already allows in logs.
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

/** The page goes offline and the server drops its connections: a page gone for good, once the server stops waiting. */
async function goAwayForGood() {
  await page.context().setOffline(true)
  await cutWire()
}

/** Run in the page: its event streams are read through a stream that stops at the first FIN event, `data: ` and the FIN
 *  frame's base64url, until `window.releaseTelefuncFin()`. Self-contained, as Playwright sends it to the page as source. */
function holdTelefuncFin() {
  const finEvent = 'data: AwAAAAAAAA\n'
  let release = () => {}
  const released = new Promise<void>((resolve) => (release = resolve))
  window.releaseTelefuncFin = release
  let finHeld = false
  const fetch = globalThis.fetch
  globalThis.fetch = async (input, init) => {
    const response = await fetch(input, init)
    const { body } = response
    if (body === null || !response.headers.get('Content-Type')?.includes('text/event-stream')) return response
    const decoder = new TextDecoder()
    let tail = '\n'
    const holdsFin = new TransformStream<Uint8Array, Uint8Array>({
      async transform(chunk, controller) {
        const text = tail + decoder.decode(chunk, { stream: true })
        tail = text.slice(-finEvent.length)
        if (!finHeld && text.includes(`\n${finEvent}`)) {
          finHeld = true
          window.holdsTelefuncFin = true
          window.telefuncFinHeld?.()
          await released
        }
        controller.enqueue(chunk)
      },
    })
    return new Response(body.pipeThrough(holdsFin), response)
  }
}
