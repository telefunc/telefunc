export { testRun }

import { test, expect, run, fetchHtml, page, getServerUrl, autoRetry } from '@brillout/test-e2e'

function testRun(cmd: 'pnpm run dev' | 'pnpm run preview') {
  run(cmd)

  test('HTML', async () => {
    const html = await fetchHtml('/')
    expect(html).toContain('<meta name="description" content="Realtime apps from simple functions." />')
    expect(html).toContain('<h1>Realtime apps from simple functions</h1>')
  })
  test('DOM', async () => {
    await page.goto(getServerUrl() + '/')
    await autoRetry(async () => {
      await page.getByRole('radio', { name: 'A room' }).check({ force: true, timeout: 1000 })
      expect(await page.getByText('Kitchen.telefunc.ts').isVisible()).toBe(true)
    })
  })
}
