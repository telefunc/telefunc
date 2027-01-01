export { testRun }

import { test, expect, run, fetchHtml, page, getServerUrl, autoRetry } from '@brillout/test-e2e'

function testRun(cmd: 'pnpm run dev' | 'pnpm run preview') {
  run(cmd, {
    tolerateError({ logSource, logText }) {
      // Chrome logs this for the landing page's canvas when it has no GPU.
      return logSource !== 'stderr' && logText.includes('GPU stall due to ReadPixels')
    },
  })

  test('HTML', async () => {
    const html = await fetchHtml('/')
    expect(html).toContain('<meta name="description" content="Realtime Functions." />')
    expect(html).toContain('<h1>Realtime Functions.</h1>')
  })
  test('DOM', async () => {
    await page.emulateMedia({ reducedMotion: 'reduce' })
    await page.goto(getServerUrl() + '/')
    const tour = page.locator('.tour')
    await tour.getByRole('button', { name: 'Play' }).waitFor()
    await tour.getByRole('button', { name: 'Files' }).click()
    await autoRetry(async () => {
      expect(await tour.textContent()).toContain('Saved beach.jpg')
    })
  })
}
