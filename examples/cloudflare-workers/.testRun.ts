export { testRun }

import { autoRetry, expect, getServerUrl, page, run, test } from '@brillout/test-e2e'

function testRun(cmd: 'pnpm run dev' | 'pnpm run preview') {
  run(cmd, {
    // The browser reports the streaming upload that Telefunc tries first, which needs HTTP/2
    tolerateError: ({ logText }) => logText.includes('ERR_ALPN_NEGOTIATION_FAILED'),
  })

  test('telefunction call and channel', async () => {
    await page.goto(getServerUrl() + '/')
    await autoRetry(async () => {
      expect(await page.textContent('#welcome')).toBe('Welcome Eva')
      expect(await page.textContent('#clock')).toContain(':')
    })
  })
}
