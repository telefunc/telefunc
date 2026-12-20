import { autoRetry, expect, expectLog, getServerUrl, page, run, test } from '@brillout/test-e2e'
import { fieldOf, listOf, numberAt, textListOf } from '../checked'
import { holdTelefuncFin } from '../utils'
import { clickRoomCard } from './testRun'

/** The FIN a WebSocket sends once its uploads took its uplink: the tag `0x03`, no channel, no seq. */
const UPLOAD_FIN = Buffer.from([3, 0, 0, 0, 0, 0, 0])

declare global {
  interface Window {
    cutTelefuncUploads?: () => Promise<void>
  }
}

run('pnpm run preview:uplink', {
  serverUrl: 'https://localhost:3000',
  serverIsReadyMessage: (log) => log.includes('Local:') && log.includes('https://localhost:3000'),
})

test('Cloudflare channels opened before and after the upload handoff receive every publish in order with zero WebSocket messages', async () => {
  const id = crypto.randomUUID()
  await page.goto(`${getServerUrl()}/room?id=${id}&page=publisher`)
  await page.locator('#hydrated').waitFor()
  expect(await clickRoomCard(page, 'order-subscribe')).toBe('subscribed')
  let wsMessagesBefore = 0
  await autoRetry(async () => {
    const counts = await clickRoomCard(page, 'uplink-counts')
    expect(numberAt(counts, 'fins')).toBe(1)
    wsMessagesBefore = numberAt(counts, 'messages')
  })
  // Channels opened after the handoff attach over an upload, and publish to both subscriptions.
  expect(await clickRoomCard(page, 'order-subscribe')).toBe('subscribed')
  expect(await clickRoomCard(page, 'uplink-publish')).toBe('published')
  const expected = Array.from({ length: 1000 }, (_, i) => `publisher:${i + 1}`)
  await autoRetry(async () => {
    const subs = listOf(fieldOf(await clickRoomCard(page, 'order-received'), 'broadcastBySub')).map(textListOf)
    expect(subs).deep.equal([expected, expected])
  })
  const wsMessagesAfter = numberAt(await clickRoomCard(page, 'uplink-counts'), 'messages')
  expect(wsMessagesAfter - wsMessagesBefore).toBe(0)
})

test('A channel whose old event stream stalls after the upload handoff reconnects and keeps working', async () => {
  const browser = page.context().browser()
  if (browser === null) throw new Error('no browser')
  const context = await browser.newContext({ ignoreHTTPSErrors: true })
  try {
    const own = await context.newPage()
    // The event stream's FIN never comes, so the switch to the WebSocket is lost after its uploads took the uplink.
    await own.addInitScript(holdTelefuncFin)
    let uploadFins = 0
    own.on('websocket', (ws) =>
      ws.on('framesent', ({ payload }) => {
        if (typeof payload !== 'string' && payload.equals(UPLOAD_FIN)) uploadFins++
      }),
    )
    await own.goto(`${getServerUrl()}/channel`)
    await own.locator('#hydrated').waitFor()
    await own.click('#connect-btn')
    await autoRetry(async () => {
      expect(uploadFins).greaterThan(0)
      expect(await own.evaluate(() => window.holdsTelefuncFin)).toBe(true)
    })
    await own.fill('#echo-input', 'recovered')
    await own.click('#send-echo-btn')
    const echo = JSON.stringify({ type: 'echo', text: 'recovered' })
    // Sent, then echoed back on the same channel.
    await autoRetry(async () => expect((await own.locator('#log').textContent())?.split(echo).length).toBe(3))
    expect(await own.locator('#log').textContent()).not.toContain('Closed:')
  } finally {
    await context.close()
  }
})

test('A message a page sends as it leaves reaches the server once after the upload handoff', async () => {
  const browser = page.context().browser()
  if (browser === null) throw new Error('no browser')
  const context = await browser.newContext({ ignoreHTTPSErrors: true })
  try {
    const own = await context.newPage()
    // The app's own beacon, then a send, heard before Telefunc's listener, as Chromium ends the page's uploads.
    await own.addInitScript(() =>
      addEventListener('pagehide', () => {
        localStorage.setItem('beacon', String(navigator.sendBeacon('/about', new Blob([new Uint8Array(30_000)]))))
        document.querySelector<HTMLButtonElement>('#send-echo-btn')?.click()
      }),
    )
    let uploadFins = 0
    own.on('websocket', (ws) =>
      ws.on('framesent', ({ payload }) => {
        if (typeof payload !== 'string' && payload.equals(UPLOAD_FIN)) uploadFins++
      }),
    )
    await own.goto(`${getServerUrl()}/channel`)
    await own.locator('#hydrated').waitFor()
    await own.click('#connect-btn')
    await autoRetry(async () => expect(uploadFins).greaterThan(0))
    // Maybe not acknowledged yet as the page leaves: with the beacon, more than a page's `keepalive` requests share.
    const uploaded = 'uploaded'.padEnd(50_000, 'w')
    await own.fill('#echo-input', uploaded)
    await own.click('#send-echo-btn')
    const echo = JSON.stringify({ type: 'echo', text: uploaded })
    // Sent, then echoed back on the same channel.
    await autoRetry(async () => expect((await own.locator('#log').textContent())?.split(echo).length).toBe(3))
    const text = `departing-${crypto.randomUUID().slice(0, 8)}`
    await own.fill('#echo-input', text)
    await own.goto('about:blank')
    expect(await receivedAtClose(text)).toBe(1)
    await own.goto(`${getServerUrl()}/about`)
    expect(await own.evaluate(() => localStorage.getItem('beacon'))).toBe('true')
    // Vite's HTTP/2 preview drops a `Connection` header from its answer to the beacon, and warns.
    expectLog('The provided connection header is not valid')
  } finally {
    await context.close()
  }
})

test('A message a page sends while it reconnects after a lost upload reaches the server once as it leaves', async () => {
  const browser = page.context().browser()
  if (browser === null) throw new Error('no browser')
  const context = await browser.newContext({ ignoreHTTPSErrors: true })
  try {
    const own = await context.newPage()
    // The page's uploads fail together on demand, as on a dropped connection, while its WebSocket stays open.
    await own.addInitScript(() => {
      const fetch = globalThis.fetch
      const cut = new AbortController()
      const uploads: Promise<Response>[] = []
      window.cutTelefuncUploads = async () => {
        cut.abort()
        await Promise.allSettled(uploads)
      }
      globalThis.fetch = (input, init) => {
        if ((init as { duplex?: string } | undefined)?.duplex !== 'half') return fetch(input, init)
        const signal = init?.signal ? AbortSignal.any([init.signal, cut.signal]) : cut.signal
        const upload = fetch(input, { ...init, signal })
        uploads.push(upload)
        return upload
      }
    })
    let uploadFins = 0
    own.on('websocket', (ws) =>
      ws.on('framesent', ({ payload }) => {
        if (typeof payload !== 'string' && payload.equals(UPLOAD_FIN)) uploadFins++
      }),
    )
    await own.goto(`${getServerUrl()}/channel`)
    await own.locator('#hydrated').waitFor()
    await own.click('#connect-btn')
    await autoRetry(async () => expect(uploadFins).greaterThan(0))
    // No new wire opens, so what the page sends from here waits in its queue.
    await own.route(/\/_telefunc/, (route) => route.abort())
    await own.routeWebSocket(/\/_telefunc/, (socket) => socket.close())
    await own.evaluate(() => window.cutTelefuncUploads?.())
    const text = `queued-${crypto.randomUUID().slice(0, 8)}`
    await own.fill('#echo-input', text)
    await own.click('#send-echo-btn')
    await own.goto('about:blank')
    expect(await receivedAtClose(text)).toBe(1)
  } finally {
    await context.close()
  }
})

/** How many times the server received echo `text`, once the channel that received it last closed: well within the 5 s
 *  it would wait for a page that may come back. */
async function receivedAtClose(text: string): Promise<number> {
  await autoRetry(() => expectLog(`[server] channel closed after: ${text}`), { timeout: 2_000 })
  const received = `[server] received: { type: 'echo', text: '${text}' }`
  let times = 0
  expectLog(received, { filter: ({ logText }) => (times += logText.split(received).length - 1) > 0 })
  return times
}
