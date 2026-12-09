import { autoRetry, expect, getServerUrl, page, run, test } from '@brillout/test-e2e'
import { upgradeStatus } from '../utils'

run('pnpm run preview')

test("the Worker's first request, a WebSocket handshake, is refused as the build's `config.channel` says", async () => {
  // The Worker answers it 400, and the preview server ends the connection without passing on an answer that isn't a
  // WebSocket (see `../@cloudflare_vite-plugin/testRun.ts`); without the build's settings, it would open (101).
  expect(await upgradeStatus(new URL(getServerUrl()).origin, '/api/tf')).toBe('no answer')
})

test('telefunction call', async () => {
  await page.goto(getServerUrl() + '/')
  await autoRetry(async () => {
    expect(await page.textContent('#greeting')).toBe('Hello world')
  })
})
