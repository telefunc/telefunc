// The test's calls to the server's test routes (testControl.ts): what the server recorded, its memory, and the faults
// it makes on the page's connections.
export {
  callServer,
  serverState,
  resetServerState,
  forceServerGc,
  serverMemory,
  runServerAction,
  cutWire,
  dropNextWebSocket,
  swallowNextWebSocketAnswer,
  closeAllConnections,
  holdNextSsePost,
  holdNextSseWire,
  holdNextSseOpen,
  heldSsePosts,
  refuseNextSsePost,
  releaseHeldSsePosts,
}

import { page, getServerUrl, sleep } from '@brillout/test-e2e'
import type { LaneView } from './lane'
import { collectGarbage, heapUsage } from './workerd-inspector'

/** Calls the server's test route `path` and returns its JSON answer; throws unless the server answers OK. From the
 *  test process, which reaches the server also while the page is offline or its link is what's being tested; or, with
 *  `fromPage`, from the page, whose sticky cookie picks its own server behind Docker's load balancer. */
async function callServer<T = unknown>(
  path: string,
  { method = 'POST', fromPage = false }: { method?: 'GET' | 'POST'; fromPage?: boolean } = {},
): Promise<T> {
  const url = `${getServerUrl()}${path}`
  const answer = fromPage ? await page.evaluate(fetchAnswer, { url, method }) : await fetchAnswer({ url, method })
  if (!answer.ok) throw new Error(`${method} ${path}: ${answer.status} ${answer.text}`)
  return JSON.parse(answer.text) as T
}

// Also runs in the page.
async function fetchAnswer({ url, method }: { url: string; method: string }) {
  const response = await fetch(url, { method })
  return { ok: response.ok, status: response.status, text: await response.text() }
}

/** What the server recorded (cleanup-state.ts): under Docker, through Redis, what every server recorded. */
async function serverState(): Promise<Record<string, string>> {
  return callServer('/api/cleanup-state', { method: 'GET' })
}

async function resetServerState() {
  await callServer('/api/cleanup-state/reset')
}

/** Forces a full GC on the page's server, so GC-driven cleanup is deterministic in tests. Returns how many values its
 *  GcRegistry still waits on, and which server it is. */
async function forceServerGc(lane: LaneView): Promise<{ tracked: number; serverId: string }> {
  if (lane.runtime !== 'cloudflare') return callServer('/api/gc', { fromPage: lane.inDocker })
  // As `/api/gc` collects where the server can.
  for (let i = 0; i < 5; i++) {
    await collectGarbage()
    await sleep(20)
  }
  return callServer('/api/gc/tracked', { method: 'GET' })
}

/** The page's server's memory after a full GC, in bytes. */
async function serverMemory(lane: LaneView): Promise<{ heapUsed: number; arrayBuffers: number }> {
  await forceServerGc(lane)
  if (lane.runtime === 'cloudflare') return heapUsage()
  return callServer('/api/memory', { method: 'GET', fromPage: lane.inDocker })
}

/** Runs what a telefunction left under `key` with `onServerAction()` (server-actions.ts), also while the page is offline. */
async function runServerAction(key: string) {
  await callServer(`/api/server-action?key=${encodeURIComponent(key)}`)
}

/** Drops the page's WebSocket and SSE connections at the server, as a failing network would. */
async function cutWire() {
  const { cut } = await callServer<{ cut: number }>('/api/wire/cut')
  if (cut === 0) throw new Error('cutWire() found no connection to cut')
}

/** The server drops the page's next WebSocket before it opens, as a brief network drop would. */
async function dropNextWebSocket() {
  await callServer('/api/wire/next-websocket?action=drop')
}

/** The server takes the page's next WebSocket upgrade, and nothing it writes on it reaches the page: the page's upgrade
 *  gets no answer while the server holds a WebSocket it opened. */
async function swallowNextWebSocketAnswer() {
  await callServer('/api/wire/next-websocket?action=swallow')
}

/** The server closes all its connections, as a shutdown does. */
async function closeAllConnections() {
  await callServer('/api/server/close-all-connections')
}

/** The server hands the page's next SSE batch POST to Telefunc only at `releaseHeldSsePosts()`, and answers it then. */
async function holdNextSsePost() {
  await callServer('/api/wire/next-sse-post?action=hold')
}

/** The POST that opens the page's next SSE wire is answered, and its first batch reaches Telefunc only at `releaseHeldSsePosts()`. */
async function holdNextSseWire() {
  await callServer('/api/wire/next-sse-post?action=hold-stream')
}

/** The server hands the POST that opens the page's next SSE wire to Telefunc only at `releaseHeldSsePosts()`. */
async function holdNextSseOpen() {
  await callServer('/api/wire/next-sse-post?action=hold-open')
}

/** How many SSE POSTs the server holds. */
async function heldSsePosts(): Promise<number> {
  return (await callServer<{ held: number }>('/api/wire/held', { method: 'GET' })).held
}

/** The server answers the page's next SSE batch POST with 400, as it does for a wire it closed. */
async function refuseNextSsePost() {
  await callServer('/api/wire/next-sse-post?action=refuse')
}

/** The server reads and answers the SSE POSTs it held; returns how many. */
async function releaseHeldSsePosts(): Promise<number> {
  return (await callServer<{ released: number }>('/api/wire/release')).released
}
