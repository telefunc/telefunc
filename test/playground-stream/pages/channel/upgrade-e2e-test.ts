// The PRIMARY behavioural oracle for the SSE→WS upgrade, kept fully black-box: a real browser, a real
// upgrade, real frames observed only through Playwright's public WebSocket inspection. Register
// `page.on('websocket')` before connecting and count each `/_telefunc` socket's received data frames.
// A committed upgrade routes the channel's ongoing traffic onto a WebSocket, so that socket's
// received-frame count climbs past a threshold and keeps climbing as ticks arrive. An aborted upgrade
// fires the same 'websocket' event on its probe socket, but that socket only carries the tiny
// PREPARE/READY/PING exchange before closing — so a frame threshold, not the event alone, separates
// commit from abort. The paired sse-only run is the control: no `/_telefunc` WebSocket may ever open.
export { testUpgrade, testOtherWireVersionAndOrigins, testWebSocketUnanswered }

import { page, test, expect, expectLog, autoRetry, getServerUrl } from '@brillout/test-e2e'
import type { Page, Request, WebSocket, WebSocketRoute } from 'playwright-chromium'
import { navigate, getResult } from '../../e2e-utils'
import { serverState, resetServerState, dropNextWebSocket, swallowNextWebSocketAnswer } from '../../control'
import type { LaneView } from '../../lane'
import type { ChannelState } from './Channel'
import { rawRequestStatus, upgradeStatus } from '../../../utils'

type FrameCounts = { received: number }

/** A wire version no server of this repo runs. */
const OLD_WIRE_VERSION = 0

/** What the test gets of `status` answering a WebSocket upgrade: Cloudflare's local preview closes the connection of an
 *  upgrade the Worker answers without a WebSocket.
 *  TODO: remove once https://github.com/cloudflare/workers-sdk/pull/17213 is released with a stable miniflare. */
function upgradeAnswer(lane: LaneView, status: number | 'no answer'): number | 'no answer' {
  return lane.runtime === 'cloudflare' ? 'no answer' : status
}

function testUpgrade(lane: LaneView) {
  const { isDev, transports } = lane
  const expectsUpgrade = lane.channel === 'upgrade'
  const isSseOnly = lane.channel === 'sse'

  if (transports.includes('ws'))
    test("a WebSocket upgrade from a page of another site is refused, and one from the server's own origin opens", async () => {
      expect(await upgradeStatus('https://another-site.example')).toBe(upgradeAnswer(lane, 403))
      expect(await upgradeStatus(new URL(getServerUrl()).origin)).toBe(101)
    })
  if (transports.includes('ws'))
    test("on Node a WebSocket handshake whose Host can't be read is answered 400, and on every runtime a request for another path is the app's", async () => {
      const handshake = [
        'Connection: Upgrade',
        'Upgrade: websocket',
        'Sec-WebSocket-Version: 13',
        'Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==',
      ]
      // On Node only: on Bun and Deno this app's static files middleware (srvx's) parses the request's URL before
      // Telefunc's `fetch()` sees it, and answers 500 itself.
      if (lane.runtime === 'node')
        expect(await rawRequestStatus(['GET /_telefunc?_telefunc=ws HTTP/1.1', 'Host: a b', ...handshake])).toBe(400)
      const { host } = new URL(getServerUrl())
      // On every runtime: a WebSocket handshake to a path that only begins like Telefunc's is the app's own request,
      // answered as the app answers a path that isn't Telefunc's.
      const appsAnswer = await rawRequestStatus(['GET /no-such-page HTTP/1.1', `Host: ${host}`])
      expect(appsAnswer).not.toBe('no answer')
      expect(await rawRequestStatus(['GET /_telefunc/other HTTP/1.1', `Host: ${host}`, ...handshake])).toBe(
        upgradeAnswer(lane, appsAnswer),
      )
      // In development Vike answers both with 500, as the playground has no error page, and logs that on stderr.
      if (isDev)
        await autoRetry(async () => {
          expectLog(/No error page found|HTTP response ← \/(no-such-page|_telefunc\/other) 500/)
        })
    })
  testOtherWireVersionAndOrigins(lane)
  if (transports.includes('ws') && lane.canCutWire) testWebSocketUnanswered()
  // The page's own channels stay on SSE here, so a WebSocket to `/_telefunc` is the client's.
  if (isSseOnly && lane.runtime !== 'cloudflare')
    test("a createClient() client's channel at the relative URL /_telefunc moves to a WebSocket", async () => {
      const framesSent: number[] = []
      const onWebSocket = (ws: WebSocket) => {
        if (!ws.url().includes('/_telefunc')) return
        const socket = framesSent.push(0) - 1
        ws.on('framesent', () => framesSent[socket]!++)
      }
      page.on('websocket', onWebSocket)
      try {
        await navigate(`${getServerUrl()}/channel`)
        const opened = await page.evaluate(() => window.openCounted!(undefined, { name: 'client', client: true }))
        expect(Object.keys(opened)).deep.equal(['id'])
        // Each of these sends is a frame of its own on the WebSocket once the upgrade committed.
        const SENDS = 10
        await autoRetry(async () => {
          const before = [...framesSent]
          for (let i = 0; i < SENDS; i++)
            expect(await page.evaluate(() => window.sendCounted!('hi', 'client'))).toBe('ack:hi')
          expect(framesSent.some((sent, socket) => sent - (before[socket] ?? 0) >= SENDS)).toBe(true)
        })
      } finally {
        page.off('websocket', onWebSocket)
      }
    })
  // ws-only (['ws']): no SSE to start from, so data-on-WS is normal and asserting it would be vacuous
  // — the existing channel suite already covers pure-WS delivery. Run only the upgrade path + control.
  if (!expectsUpgrade && !isSseOnly) return

  const label = expectsUpgrade ? 'upgrade' : 'upgrade control (sse-only)'
  const UPSTREAM_SENDS = 25
  // Comfortably above an aborted probe's handshake frames, comfortably below steady-state traffic.
  const DATA_FRAME_THRESHOLD = 10

  test(`${label}: the SSE→WS upgrade commits once and the upgraded wire delivers exactly once [${transports.join(',')}]`, async () => {
    // Count frames per `/_telefunc` socket. Registered BEFORE connect so the probe and the upgraded
    // wire are both observed; Vite's dev HMR socket is excluded by the URL filter.
    const sockets: FrameCounts[] = []
    const onWebSocket = (ws: WebSocket) => {
      if (!ws.url().includes('/_telefunc')) return
      const counts: FrameCounts = { received: 0 }
      sockets.push(counts)
      ws.on('framereceived', () => counts.received++)
    }
    page.on('websocket', onWebSocket)
    try {
      await resetServerState()
      await navigate(`${getServerUrl()}/channel`)

      await page.click('#channel-connect')
      await autoRetry(async () => {
        const state = await getResult<ChannelState>('#channel-state')
        expect(state.connected).toBe(true)
        expect(state.welcomeReceived).toBe(true)
      })

      await page.click('#channel-test-upstream-open')
      let channelId: string | null = null
      await autoRetry(async () => {
        const state = await getResult<ChannelState>('#channel-state')
        expect(state.upstreamReconnectChannelId).not.toBe(null)
        channelId = state.upstreamReconnectChannelId
      })

      await page.click('#channel-test-multi')
      await page.click('#channel-test-binary')
      for (let i = 0; i < UPSTREAM_SENDS; i++) {
        await page.click('#channel-test-upstream-send')
      }

      if (expectsUpgrade) {
        // A `/_telefunc` WebSocket must carry the channel's ongoing traffic: its received data-frame
        // count crosses the threshold and is still climbing as the app's tick counter advances.
        let carrier: FrameCounts | undefined
        await autoRetry(async () => {
          carrier = sockets.find((s) => s.received > DATA_FRAME_THRESHOLD)
          expect(carrier).not.toBe(undefined)
        })
        const receivedBefore = carrier!.received
        const tickBefore = (await getResult<ChannelState>('#channel-state')).tickCount
        await autoRetry(async () => {
          const state = await getResult<ChannelState>('#channel-state')
          expect(state.tickCount).greaterThan(tickBefore)
          expect(carrier!.received).greaterThan(receivedBefore)
        })
      }

      await autoRetry(async () => {
        const ss = await serverState()
        expect(ss[`upstream_${channelId}_receivedCount`]).toBe(String(UPSTREAM_SENDS))
        expect(ss[`upstream_${channelId}_lastSeq`]).toBe(String(UPSTREAM_SENDS))
        expect(ss[`upstream_${channelId}_hasGap`]).toBe('false')
      })

      await autoRetry(async () => {
        const state = await getResult<ChannelState>('#channel-state')
        expect(state.tickCount).toBe(state.lastTickServerCount)
        expect(state.tickWentBackward).toBe(false)
        expect(state.multiCh1IsMonotonic).toBe(true)
        expect(state.multiCh2IsMonotonic).toBe(true)
        expect(state.binaryRoundTripOk).toBe(true)
        expect(state.binaryByteCount).toBe(256 * 4096)
      })

      if (!expectsUpgrade) {
        // Control: sse-only carries everything over SSE, so no `/_telefunc` WebSocket ever opens. This
        // assertion CAN fail — it fails the instant an upgrade wrongly fires on the sse-only path.
        expect(sockets.length).toBe(0)
      }
    } finally {
      page.off('websocket', onWebSocket)
    }
  })

  if (!expectsUpgrade) return

  // The server moves a page's publishes to the WebSocket at the barrier, and ends the old wire with a FIN; the page
  // takes the WebSocket's frames once that FIN came. Holding the FIN lands a publish between the two, whole or with its
  // body's end after.
  for (const { bytes, what, bodyHeld } of [
    { bytes: 1024, what: 'arrives whole', bodyHeld: false },
    { bytes: 4 * 1024 * 1024, what: 'starts arriving', bodyHeld: true },
  ]) {
    test(`${label}: a publish that ${what} before the page takes the new wire over reaches the page [${transports.join(',')}]`, async () => {
      const browser = page.context().browser()
      if (browser === null) throw new Error('no browser')
      const context = await browser.newContext()
      const routed = await context.newPage()
      const acrossFlip = async () => {
        const state: unknown = JSON.parse((await routed.textContent('#channel-state')) ?? 'null')
        return typeof state === 'object' && state !== null && 'acrossFlip' in state ? state.acrossFlip : undefined
      }
      try {
        const gate = await holdFlip(routed, bytes / 2)
        await navigate(`${getServerUrl()}/channel`, undefined, routed)
        await routed.click('#channel-test-across-flip')
        await autoRetry(async () => expect(await acrossFlip()).not.toBe(null))
        await gate.committed
        gate.countFromHere()
        await routed.evaluate((n) => {
          if (!window.publishAcrossFlip) throw new Error('no publishAcrossFlip')
          return window.publishAcrossFlip(n)
        }, bytes)
        void routed.evaluate(() => {
          if (!window.sendAcrossFlip) throw new Error('no sendAcrossFlip')
          return window.sendAcrossFlip()
        })
        await autoRetry(() => expect(gate.passedBytes()).greaterThan(bytes / 2))
        if (!bodyHeld) {
          // The whole publish reached the page, which holds it till the FIN.
          await autoRetry(() => expect(gate.passedBytes()).greaterThanOrEqual(bytes))
          await routed.evaluate(() => new Promise((resolve) => setTimeout(resolve, 100)))
          expect(await acrossFlip()).deep.equal({ received: [] })
        }
        expect((await gate.flip()) > 0).toBe(bodyHeld)
        await autoRetry(async () => expect(await acrossFlip()).deep.equal({ received: [bytes] }))
      } finally {
        await context.close()
      }
    })
  }
}

/** Routes `target`'s wires through the test: the old wire's FIN, the server's commit, reaches the page only by
 *  `flip()`, which then passes what it held of the page's WebSocket past `heldPast` bytes, once the page's first send
 *  after the commit shows it took the wire. */
async function holdFlip(target: Page, heldPast: number) {
  const held: Buffer[] = []
  let counted = false
  let passed = 0
  let toPage: WebSocketRoute | undefined
  let tookWire: () => void
  const tookWireP = new Promise<void>((resolve) => (tookWire = resolve))
  let serverCommitted: () => void
  const committed = new Promise<void>((resolve) => (serverCommitted = resolve))
  await target.exposeFunction('telefuncFinHeld', () => serverCommitted())
  // The page's event streams are read through a stream that stops at the first FIN event, `data: ` and the FIN frame's
  // base64url, until the test releases it.
  await target.addInitScript(() => {
    const finEvent = 'data: AwAAAAAAAA\n'
    let release = () => {}
    const released = new Promise<void>((resolve) => (release = resolve))
    window.releaseTelefuncFin = release
    let finHeld = false
    const fetch = window.fetch
    window.fetch = async (...args) => {
      const response = await fetch(...args)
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
            window.telefuncFinHeld?.()
            await released
          }
          controller.enqueue(chunk)
        },
      })
      return new Response(body.pipeThrough(holdsFin), response)
    }
  })
  await target.routeWebSocket(/\/_telefunc/, (ws) => {
    const server = ws.connectToServer()
    toPage = ws
    ws.onMessage((message) => {
      if (bytesOf(message).includes('after-flip')) tookWire()
      server.send(message)
    })
    server.onMessage((message) => {
      const bytes = bytesOf(message)
      if (counted && passed > heldPast) return void held.push(bytes)
      if (counted) passed += bytes.length
      ws.send(message)
    })
  })
  return {
    committed,
    countFromHere: () => void (counted = true),
    passedBytes: () => passed,
    flip: async () => {
      await target.evaluate(() => window.releaseTelefuncFin?.())
      await tookWireP
      counted = false
      if (toPage === undefined) throw new Error("the page's WebSocket wasn't routed")
      for (const message of held) toPage.send(message)
      return held.length
    },
  }
}

declare global {
  interface Window {
    /** The across-flip row's publish of `bytes`, and its send once the page took the new wire. */
    publishAcrossFlip?: (bytes: number) => Promise<unknown>
    sendAcrossFlip?: () => Promise<unknown>
    /** `holdFlip`'s: the page's old wire's FIN reached it and is held, and what releases it. */
    telefuncFinHeld?: () => void
    releaseTelefuncFin?: () => void
  }
}

/** A routed WebSocket message's bytes, a copy of them. */
const bytesOf = (message: string | Buffer) =>
  typeof message === 'string' ? Buffer.from(message) : Buffer.from(message)

/** What a page on another wire version is told, and the refusals of forged or odd Origin headers. */
function testOtherWireVersionAndOrigins(lane: LaneView) {
  const { transports } = lane
  if (transports.includes('ws'))
    test('a page on another wire version is told to reload: its WebSocket opens, then closes with the code a page reloads on', async () => {
      const url = new URL(`/_telefunc?_telefunc=ws&wire=${OLD_WIRE_VERSION}`, getServerUrl())
      url.protocol = url.protocol === 'https:' ? 'wss:' : 'ws:'
      const ws = new globalThis.WebSocket(url)
      const closed = await new Promise<{ code: number; reason: string }>((resolve, reject) => {
        ws.onclose = (event) => resolve({ code: event.code, reason: event.reason })
        ws.onerror = () => reject(new Error('The WebSocket failed before it closed'))
      })
      expect(closed).deep.equal({ code: 4001, reason: 'reload the page' })
    })
  if (transports.includes('sse'))
    test('a page on another wire version is told to reload: its SSE request is refused `reload`', async () => {
      const resp = await fetch(`${getServerUrl()}/_telefunc?_telefunc=sse&wire=${OLD_WIRE_VERSION}`, {
        method: 'POST',
        headers: { 'x-telefunc-request': 'sse' },
        body: new Uint8Array(4),
      })
      expect(resp.status).toBe(409)
      expect(resp.headers.get('content-type')).toMatch(/^text\/vnd\.telefunc\.refusal; kind=reload;/)
      expect(await resp.text()).toBe('The server runs another wire version: reload the page.')
    })
  if (transports.includes('ws'))
    test('WebSocket upgrades with forged or odd Origin headers are all refused, and the log stays bounded', async () => {
      const origins = [
        // `data:` parses, and its origin is the opaque `null`.
        'data:,x',
        'null',
        `blob:https://${'a'.repeat(4000)}.example/id`,
        `${'s'.repeat(8000)}://x`,
        ...Array.from({ length: 30 }, (_, i) => `https://forged-${i}.example`),
      ]
      for (const origin of origins) expect(await upgradeStatus(origin)).toBe(upgradeAnswer(lane, 403))
      await autoRetry(async () => {
        expectLog(/WebSocket upgrades from more than 20 origins were refused/, {
          filter: (log) => log.logSource === 'stderr',
        })
      })
      const lines: string[] = []
      expectLog(/WebSocket upgrades? from/, {
        filter: (log) => {
          if (log.logSource !== 'stderr' || !/WebSocket upgrades? from/.test(log.logText)) return false
          lines.push(...log.logText.split('\n').filter((line) => /WebSocket upgrades? from/.test(line)))
          return true
        },
      })
      expect(lines.length).lessThanOrEqual(21)
      for (const line of lines) expect(line.length).lessThan(1000)
    })
}

/** A page with ['ws', 'sse'] whose WebSocket upgrade gets no answer, or is dropped before it opens. */
function testWebSocketUnanswered() {
  for (const [what, arm] of [
    ["gets no answer, as behind a proxy that loses the server's answer,", swallowNextWebSocketAnswer],
    ['is dropped before it opens', dropNextWebSocket],
  ] as const)
    test(`a page with ['ws', 'sse'] whose WebSocket upgrade ${what} opens its channel over SSE, and every message arrives once`, async () => {
      await navigate(`${getServerUrl()}/channel`)
      let sseOpens = 0
      const onRequest = (request: Request) => {
        const url = new URL(request.url())
        if (url.searchParams.get('_telefunc') === 'sse' && request.headers().accept === 'text/event-stream') sseOpens++
      }
      page.on('request', onRequest)
      try {
        await arm()
        const opened = await page.evaluate(() => window.openCounted!(['ws', 'sse']))
        if (!('id' in opened)) throw new Error(`The channel ended before it opened: ${opened.ended}`)
        const sent = ['one', 'two', 'three']
        for (const msg of sent) expect(await page.evaluate((msg) => window.sendCounted!(msg), msg)).toBe(`ack:${msg}`)
        expect(sseOpens).toBe(1)
        expect(JSON.parse((await serverState())[`counted_${opened.id}`] ?? '[]')).deep.equal(sent)
      } finally {
        page.off('request', onRequest)
      }
    })
}
