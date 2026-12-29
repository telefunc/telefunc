export { testRun }

import { autoRetry, expect, getServerUrl, page, run, test } from '@brillout/test-e2e'
import { upgradeStatus } from '../utils'

function testRun(cmd: 'pnpm run dev' | 'pnpm run preview') {
  run(cmd, {
    // The SSE channel tries a streaming upload, which Chromium can't make over http: and reports as a
    // `net::ERR_ALPN_NEGOTIATION_FAILED` browser error; the channel falls back to batch POSTs.
    tolerateError: (log) => log.logText.includes('ERR_ALPN_NEGOTIATION_FAILED'),
  })

  if (cmd === 'pnpm run preview') {
    test("the Worker's first request, a WebSocket handshake, is refused as the build's `config.channel` says", async () => {
      // The Worker answers it 400, which the preview server of @cloudflare/vite-plugin, handing upgrades to the Worker,
      // passes on; without the build's settings, it would open (101).
      expect(await upgradeStatus(new URL(getServerUrl()).origin, '/api/tf')).toBe(400)
    })
  }

  test('telefunction call', async () => {
    await page.goto(getServerUrl() + '/')
    await autoRetry(async () => {
      expect(await page.textContent('#greeting')).toBe('Hello world')
    })
  })

  test("the Worker checks nothing, as `vite.config.ts`'s `config.shield` says", async () => {
    await autoRetry(async () => {
      expect(await page.textContent('#unchecked')).toBe('Hello 42, Hello again 42')
    })
  })
}
