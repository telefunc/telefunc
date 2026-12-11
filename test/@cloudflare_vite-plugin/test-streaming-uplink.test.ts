import { autoRetry, expect, getServerUrl, page, run, test } from '@brillout/test-e2e'
import { fieldOf, numberAt, textListOf } from '../checked'
import { clickRoomCard } from './testRun'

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
    const received = textListOf(fieldOf(await clickRoomCard(page, 'order-received'), 'broadcast'))
    expect(received.filter((text, i) => received.indexOf(text) === i)).deep.equal(expected)
    expect(received.filter((text, i) => received.indexOf(text) !== i)).deep.equal(expected)
  })
  const wsMessagesAfter = numberAt(await clickRoomCard(page, 'uplink-counts'), 'messages')
  expect(wsMessagesAfter - wsMessagesBefore).toBe(0)
})
