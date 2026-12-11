export { testRun }

import { page, test, expect, expectLog, run, getServerUrl, autoRetry, fetchHtml } from '@brillout/test-e2e'
import { testCounter } from '../utils'
import { readFileSync } from 'node:fs'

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
    test('a plain call loads no more script, and reading a stream loads the streams code', async () => {
      const { streams, channels, pageScripts } = clientCode('/pages/index')
      // Only channel code holds this text: the channels chunk has it, and none of the page's own scripts.
      const channelCodeText = "can't be combined with `ack: true`"
      expect(channels.some((script) => readScript(script).includes(channelCodeText))).toBe(true)
      for (const script of pageScripts) expect(readScript(script)).not.toContain(channelCodeText)
      const requested: string[] = []
      const onRequest = (request: { url(): string }) => {
        const { pathname } = new URL(request.url())
        if (pathname.endsWith('.js') || pathname === '/_telefunc') requested.push(pathname)
      }
      page.on('request', onRequest)
      try {
        // The page makes a plain call as it hydrates.
        await page.goto(`${getServerUrl()}/`)
        await autoRetry(async () => {
          expect(await page.textContent('body')).toContain('Welcome Eva')
        })
        expect(requested.slice(requested.indexOf('/_telefunc')).join(' ')).toBe('/_telefunc')

        requested.length = 0
        await page.getByRole('button', { name: 'Read stream' }).click()
        await autoRetry(async () => {
          expect(await page.textContent('output')).toBe('hello stream')
        })
        const scripts = [...new Set(requested.filter((path) => path.endsWith('.js')))].sort()
        expect(scripts).toContain(streams.chunk)
        expect(scripts).deep.equal(streams.scripts)
      } finally {
        page.off('request', onRequest)
      }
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

/** The page's scripts, and those the streams and channels code add, by Vike's manifest of the client build. */
function clientCode(pageId: string) {
  const manifest: Record<string, { file: string; imports?: string[] }> = JSON.parse(
    readFileSync(new URL('./dist/nested/assets.json', import.meta.url), 'utf8'),
  )
  const closure = (key: string, into = new Set<string>()) => {
    const chunk = manifest[key]
    if (!chunk) throw new Error(`The manifest has no chunk ${key}`)
    if (into.has(`/${chunk.file}`)) return into
    into.add(`/${chunk.file}`)
    for (const imported of chunk.imports ?? []) closure(imported, into)
    return into
  }
  const entry = (path: string) => {
    const key = Object.keys(manifest).find((key) => key.endsWith(path))
    if (!key) throw new Error(`The manifest has no chunk ${path}`)
    return key
  }
  const pageScripts = closure(`virtual:vike:page-entry:client:${pageId}`)
  const added = (key: string) => [...closure(key)].filter((script) => !pageScripts.has(script)).sort()
  const streams = entry('/wire-protocol/values/client/streams.js')
  return {
    streams: { chunk: `/${manifest[streams]!.file}`, scripts: added(streams) },
    channels: added(entry('/wire-protocol/values/client/chunks/channels.js')),
    pageScripts,
  }
}

function readScript(script: string): string {
  return readFileSync(new URL(`./dist/nested/client${script}`, import.meta.url), 'utf8')
}
