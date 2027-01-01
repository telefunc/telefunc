export { testRun }

import { WIRE_VERSION } from '../../packages/telefunc/wire-protocol/constants'
import {
  page,
  test,
  expect,
  expectLog,
  run,
  getServerUrl,
  autoRetry,
  fetchHtml,
  editFile,
  editFileRevert,
  sleep,
} from '@brillout/test-e2e'
import { testCounter } from '../utils'

function testRun(cmd: 'pnpm run dev' | 'pnpm run preview') {
  run(cmd, {
    serverIsReadyMessage: (log) =>
      log.includes('Listening on') ||
      log.includes('Server running at') ||
      (log.includes('Local:') && log.includes('http://localhost:3000')),
  })

  const isDev = cmd === 'pnpm run dev'

  test('hello', async () => {
    {
      const html = await fetchHtml('/')
      expect(html).toContain('Loading...')
      expect(html).not.toContain('Eva')
    }
    {
      page.goto(`${getServerUrl()}/`)
      // `autoRetry` to ensure that async JavaScript has loaded & executed
      await autoRetry(async () => {
        expect(await page.textContent('body')).toContain('Welcome Eva')
      })
      expect(await page.textContent('body')).not.toContain('Loading')
    }
  })

  test('counter', async () => {
    await testCounter()
  })

  test("error responses don't accumulate Content-Type headers", async () => {
    for (let i = 0; i < 3; i++) {
      const resp = await fetch(`${getServerUrl()}/_telefunc?wire=${WIRE_VERSION}`, {
        method: 'POST',
        headers: { 'x-telefunc-request': 'txt' },
        body: 'not-json',
      })
      expect(resp.status).toBe(400)
      expect(resp.headers.get('content-type')).toBe('text/plain')
    }
    if (isDev) {
      expectLog("Telefunc request body couldn't be parsed", { filter: (log) => log.logSource === 'stderr' })
    }
  })

  test('a form POST without the `x-telefunc-request` header is rejected', async () => {
    // Without either of Telefunc's marks, the request is the app's.
    for (const [action, status, text] of [
      ['/_telefunc', 404, 'Not found'],
      ['/_telefunc?_telefunc=txt', 400, 'Malformed Telefunc Request'],
    ] as const) {
      await page.goto(`${getServerUrl()}/`)
      const responsePromise = page.waitForResponse(
        (resp) => resp.url() === `${getServerUrl()}${action}` && resp.request().isNavigationRequest(),
      )
      await page.evaluate((action) => {
        const form = document.createElement('form')
        form.method = 'POST'
        form.enctype = 'text/plain'
        form.action = action
        const input = document.createElement('input')
        input.type = 'hidden'
        input.name = '{"file":"/pages/index/Hello.telefunc.ts","name":"onLoad","args":[{"name":"Jon"}],"ignored":"'
        input.value = '"}'
        form.appendChild(input)
        document.body.appendChild(form)
        form.submit()
      }, action)
      const resp = await responsePromise
      expect(resp.request().headers()['x-telefunc-request']).toBe(undefined)
      expect(resp.status()).toBe(status)
      expect(await resp.text()).toBe(text)
    }
    expectLog('the server responded with a status of 404', { filter: (log) => log.logSource === 'Browser Error' })
    expectLog('the server responded with a status of 400', { filter: (log) => log.logSource === 'Browser Error' })
    if (isDev) {
      expectLog('The `x-telefunc-request` header of the HTTP request is missing', {
        filter: (log) => log.logSource === 'stderr',
      })
    }
  })

  test('a call with arguments of another type is refused', async () => {
    const isRefusal = (issue: string) => (log: { logSource: string; logText: string }) => {
      if (log.logSource !== 'stderr' || !log.logText.includes(issue)) return false
      // Only in development, as it can hold secrets
      return log.logText.includes('some-secret') === isDev
    }

    expect(await callOnLoad([{ name: 'Jon' }])).deep.equal({ status: 200, message: 'Welcome Jon' })
    expect(await callOnLoad([{ name: ['some-secret'] }])).deep.equal(REFUSED)
    expectLog('Shield Validation Error: onLoad() (/pages/index/Hello.telefunc.ts)', {
      filter: isRefusal('0.name: Expected `string`, got `array`'),
    })
    expect(await callOnLoad([{ name: 'Jon' }, 'some-secret'])).deep.equal(REFUSED)
    expectLog('Shield Validation Error', { filter: isRefusal('1: Unexpected `string`') })
  })

  if (isDev) {
    test('an edited type counts for the next call', async () => {
      const jon = [{ name: 'Jon' }]
      const aged = [{ name: 'Jon', age: 30 }]
      expect(await callOnLoad(jon)).deep.equal({ status: 200, message: 'Welcome Jon' })

      editFile('./pages/index/User.ts', (code) => code.replace('name: string', 'name: string; age: number'))
      await autoRetry(async () => expect(await callOnLoad(jon)).deep.equal(REFUSED))
      expect(await callOnLoad(aged)).deep.equal({ status: 200, message: 'Welcome Jon' })

      // Vite's watcher ignores a second change to the same file within 50 ms.
      await sleep(100)
      editFile('./pages/index/User.ts', (code) => code.replace('age: number', 'age: Missing'))
      await autoRetry(async () => expect((await callOnLoad(jon)).status).toBe(500))
      expectLog("The type of the argument `0.age` of `onLoad()` isn't known to TypeScript", {
        filter: (log) => log.logSource === 'stderr',
      })

      await sleep(100)
      editFileRevert()
      await autoRetry(async () => expect(await callOnLoad(jon)).deep.equal({ status: 200, message: 'Welcome Jon' }))
      expectLog('Shield Validation Error', { filter: (log) => log.logSource === 'stderr' })
    })
  }
}

const REFUSED = { status: 422, message: 'Shield Validation Error' }

async function callOnLoad(args: unknown[]) {
  const response = await fetch(`${getServerUrl()}/_telefunc?wire=${WIRE_VERSION}`, {
    method: 'POST',
    headers: { 'x-telefunc-request': 'txt' },
    body: JSON.stringify({
      file: '/pages/index/Hello.telefunc.ts',
      name: 'onLoad',
      args,
    }),
  })
  const text = await response.text()
  if (response.status !== 200) return { status: response.status, message: text }
  return { status: 200, message: JSON.parse(text).ret.message }
}
