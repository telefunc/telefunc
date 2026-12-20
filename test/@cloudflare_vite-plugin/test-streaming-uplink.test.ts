import { autoRetry, expect, getServerUrl, page, run, test } from '@brillout/test-e2e'
import { fieldOf, listOf, numberAt, textListOf } from '../checked'
import { holdTelefuncFin } from '../utils'
import { clickRoomCard } from './testRun'

/** The FIN a WebSocket sends once its uploads took its uplink: the tag `0x03`, no channel, no seq. */
const UPLOAD_FIN = Buffer.from([3, 0, 0, 0, 0, 0, 0])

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
