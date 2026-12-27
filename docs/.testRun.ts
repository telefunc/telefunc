export { testRun }

import { test, expect, run, fetchHtml, page, getServerUrl, autoRetry } from '@brillout/test-e2e'

function testRun(cmd: 'pnpm run dev' | 'pnpm run preview') {
  run(cmd, {
    // Chrome logs this for the landing page's canvas when it has no GPU
    tolerateError: ({ logText }) => logText.includes('GPU stall due to ReadPixels'),
  })

  test('HTML', async () => {
    const html = await fetchHtml('/')
    expect(html).toContain('<meta name="description" content="Build realtime apps with simple functions." />')
    expect(html).toContain('<h1>Build realtime apps with simple functions</h1>')
  })
  test('DOM', async () => {
    await page.goto(getServerUrl() + '/')
    // A card moved in one window also moves in the other
    const card = page.locator('.window').first().getByRole('button', { name: 'Export invoices' })
    const copy = page.locator('.window').last().getByRole('button', { name: 'Export invoices' })
    await autoRetry(async () => {
      const text = await card.textContent({ timeout: 1000 })
      if (text?.includes('To do')) await card.press('ArrowRight', { timeout: 1000 })
      expect(await card.textContent()).toContain('Doing')
    })
    await autoRetry(async () => {
      expect(await copy.textContent()).toContain('Doing')
    })
  })
}
