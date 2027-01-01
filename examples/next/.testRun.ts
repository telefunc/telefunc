import { WIRE_VERSION } from '../../packages/telefunc/wire-protocol/constants'
import { page, test, expect, run, getServerUrl, autoRetry, fetch, fetchHtml } from '@brillout/test-e2e'

export { testRun }

function testRun(cmd: `pnpm run ${'dev' | 'prod'}${'' | ':webpack'}`) {
  run(cmd, {
    serverIsReadyMessage: 'Ready in',
    // `next dev` warns when the CI machine's disk is busy.
    tolerateError: (log) => log.logText.includes('Slow filesystem detected'),
    /* Debug Next.js in GitHub Actions:
    debug: true,
    additionalTimeout: 240 * 1000,
    serverIsReadyDelay: 20 * 1000,
    //*/
  })

  // The first request: no page has loaded the telefunction's file yet
  test('Telefunction call before any page', async () => {
    const response = await fetch(`${getServerUrl()}/_telefunc?wire=${WIRE_VERSION}`, {
      method: 'POST',
      headers: { 'x-telefunc-request': 'txt' },
      body: JSON.stringify({
        file: '/components/TodoList.telefunc.ts',
        name: 'onNewTodo',
        args: [{ text: 'Buy tea' }],
      }),
    })
    expect(response.status).toBe(200)
  })

  test('To-do list and context', async () => {
    const html = await fetchHtml('/')
    expect(html).toContain('<h1>Elisabeth&#x27;s to-do list</h1>')
    expect(html).toContain('<li>Buy milk</li>')
    expect(html).toContain('<li>Buy strawberries</li>')
    await page.goto(`${getServerUrl()}/`)
    const text = await page.textContent('body')
    expect(text).toContain("Elisabeth's to-do list")
    expect(text).toContain('Buy milk')
    expect(text).toContain('Buy strawberries')
  })

  test('Add to-do item', async () => {
    await page.fill('input[type="text"]', 'Buy bananas')
    await page.click('button[type="submit"]')
    await autoRetry(async () => {
      expect(await page.textContent('body')).toContain('Buy bananas')
    })
  })

  test('New to-do item is persisted & rendered to HTML', async () => {
    const html = await fetchHtml('/')
    expect(html).toContain('<li>Buy bananas</li>')
  })
}
