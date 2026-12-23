export { testRun }

import { page, test, expect, expectLog, run, getServerUrl, autoRetry, fetchHtml } from '@brillout/test-e2e'
import type { Request } from 'playwright-chromium'
import { testCounter } from '../utils'

function testRun(cmd: 'pnpm run dev' | 'pnpm run preview') {
  run(cmd, {
    serverIsReadyMessage: (log) =>
      log.includes('Listening on') ||
      log.includes('Server running at') ||
      (log.includes('Local:') && log.includes('http://localhost:3000')),
    // Chrome logs it for a channel's streaming upload over HTTP/1.1, which it refuses.
    tolerateError: (log) => log.logText.includes('ERR_ALPN_NEGOTIATION_FAILED'),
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
      const resp = await fetch(`${getServerUrl()}/_telefunc`, {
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

  if (!isDev) {
    test('the streams and channels code loads on the first call that needs it', async () => {
      const scripts: string[] = []
      const onRequest = (request: Request) => {
        const { pathname } = new URL(request.url())
        if (pathname.endsWith('.js')) scripts.push(pathname)
      }
      page.on('request', onRequest)
      for (const [button, result] of [
        ['Read stream', ['hello stream']],
        ['Upload', ['A', 'function', 'B']],
        ['Call back', 'called back'],
      ] as const) {
        scripts.length = 0
        await page.goto(`${getServerUrl()}/`)
        await autoRetry(async () => {
          expect(await page.textContent('body')).toContain('Welcome Eva')
        })
        expect(await isOnDemandCodeLoaded(scripts)).toBe(false)

        await page.click(`text="${button}"`)
        await autoRetry(async () => {
          expect(await page.textContent('output')).toBe(JSON.stringify(result))
        })
        expect(await isOnDemandCodeLoaded(scripts)).toBe(true)
      }
      page.off('request', onRequest)
    })

    test('shield() generation', async () => {
      {
        const resp = await makeTelefuncHttpRequest('Jon')
        expect(resp.status).toBe(200)
        const { ret } = await resp.json()
        expect(ret.message).toBe('Welcome Jon')
      }
      {
        const resp = await makeTelefuncHttpRequest(1337)
        expect(resp.status).toBe(422)
        expect(await resp.text()).toBe('Shield Validation Error')
        // [14:10:31.724][/.test-preview.test.ts][pnpm run preview][stderr] Shield Validation Error: the arguments passed to the telefunction onLoad() (/pages/index/Hello.telefunc.ts) have the wrong type. Arguments: `[{"name":1337}]`. Wrong type: [root] > [tuple: element 0] > [object: value of key `name`] is `number` but should be `string`.
        expectLog('Shield Validation Error', {
          filter: (log) =>
            log.logSource === 'stderr' && log.logText.includes('onLoad()') && log.logText.includes('Hello.telefunc.ts'),
        })
      }
    })
  }
}

async function makeTelefuncHttpRequest(name: string | number) {
  const resp = await fetch(`${getServerUrl()}/_telefunc`, {
    method: 'POST',
    headers: { 'x-telefunc-request': 'txt' },
    body: JSON.stringify({
      file: '/pages/index/Hello.telefunc.ts',
      name: 'onLoad',
      args: [{ name }],
    }),
  })
  return resp
}

/** Whether `scripts` hold modules of the streams and channels code, as `vite.config.ts` lists them. */
async function isOnDemandCodeLoaded(scripts: string[]): Promise<boolean> {
  const resp = await fetch(`${getServerUrl()}/chunk-modules.json`)
  const chunkModules: Record<string, string[]> = await resp.json()
  const modules = scripts.flatMap((script) => chunkModules[script])
  return modules.some((id) => ON_DEMAND_MODULE.test(id))
}
/** Every call reads its `Session`. */
const ON_DEMAND_MODULE = /\/wire-protocol\/(values\/client\/response|channel\/client)\/(?!Session\.js)/
