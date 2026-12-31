export { testRun }

import { test, expect, run, fetchHtml, page, getServerUrl, autoRetry } from '@brillout/test-e2e'

function testRun(cmd: 'pnpm run dev' | 'pnpm run preview') {
  run(cmd, {
    tolerateError({ logSource, logText }) {
      // The /start page includes the guides for all frameworks.
      if (logSource === 'stderr') return logText.includes('Some chunks are larger than 700 kB after minification')
      // Chrome logs this for the landing page's canvas when it has no GPU.
      return logText.includes('GPU stall due to ReadPixels')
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
    const film = page.locator('.film').first()
    await film.getByRole('button', { name: 'Play' }).waitFor()
    const screens = film.locator('.screen')
    await screens.first().getByRole('button', { name: 'Pricing page' }).press('ArrowLeft')
    await autoRetry(async () => {
      for (const screen of [screens.first(), screens.nth(1)]) {
        const card = await screen.locator('[data-card="pricing"]').evaluate(center)
        const column = await screen.getByText('Doing', { exact: true }).evaluate(center)
        expect(card).to.be.closeTo(column, 1)
      }
    })
  })
}

function center(element: Element) {
  const { left, width } = element.getBoundingClientRect()
  return left + width / 2
}
