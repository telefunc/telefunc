export { testCounter }
export { testRunClassic }
export { withNetworkConditions }
export { newCDPSession }
export { sendRefusedWarning }
export { upgradeStatus }
export { rawRequestStatus }
export { exposeSendUnreadable, sessionEndedByUnreadable }
export { holdTelefuncFin }
export { testSessionEnd }
export type { SessionEndPage }

import {
  page,
  expect,
  autoRetry,
  run,
  skip,
  test,
  fetchHtml,
  getServerUrl,
  editFile,
  editFileRevert,
  sleep,
} from '@brillout/test-e2e'
import type { Page } from 'playwright-chromium'
import { request as httpRequest } from 'node:http'
import { request as httpsRequest } from 'node:https'
import { randomBytes } from 'node:crypto'
import { connect } from 'node:net'
import { once } from 'node:events'

const sendRefusedWarning = 'A channel refused a `send()`'

/** What each channel of a page's connection reads as the server ends the page's session for a frame it can't read
 *  (packages/telefunc/wire-protocol/channel/endCause.ts, `unreadable`). */
const sessionEndedByUnreadable =
  "Channel closed: the page's connection ended: The server can't read what the page sent on its connection."

declare global {
  interface Window {
    /** Sends a frame the server can't read on the page's newest open WebSocket; false where it has none. */
    sendUnreadable?: () => boolean
    /** Each of the page's WebSockets that closed, in order: the code and reason the browser handed the page. */
    socketCloses?: { code: number; reason: string }[]
    /** `holdTelefuncFin()`'s: the page's old wire's FIN reached it and is held, and what
     *  releases it. */
    holdsTelefuncFin?: boolean
    telefuncFinHeld?: () => void
    releaseTelefuncFin?: () => void
  }
}

/** For `addInitScript`: `window.sendUnreadable()`, as a page that breaks the protocol would send it: a frame of a tag no
 *  version has (packages/telefunc/wire-protocol/wire/tags.ts), which names no channel; and `window.socketCloses`. */
function exposeSendUnreadable() {
  const sockets: WebSocket[] = []
  const closes: { code: number; reason: string }[] = []
  window.socketCloses = closes
  const PageWebSocket = window.WebSocket
  window.WebSocket = class extends PageWebSocket {
    constructor(url: string | URL, protocols?: string | string[]) {
      super(url, protocols)
      sockets.push(this)
      this.addEventListener('close', ({ code, reason }) => void closes.push({ code, reason }))
    }
  }
  window.sendUnreadable = () => {
    const socket = sockets.findLast(({ readyState }) => readyState === PageWebSocket.OPEN)
    socket?.send(new Uint8Array([0x0f, 0, 0]))
    return socket !== undefined
  }
}

/** A page whose channels run on a WebSocket, for `testSessionEnd()`. */
type SessionEndPage = {
  title: string
  /** Opens `own`'s channels, and resolves once they run on its WebSocket. */
  open: (own: Page) => Promise<void>
  /** Throws until each of `own`'s channels read `sessionEndedByUnreadable`. */
  ended: (own: Page) => Promise<void>
}

/** Whether the runtime's WebSocket close hands the browser's page the code and the reason the server closed it with,
 *  which carry the end of its session. */
function testSessionEnd({ title, open, ended }: SessionEndPage) {
  test(title, async () => {
    const browser = page.context().browser()
    if (browser === null) throw new Error('no browser')
    // A page of its own: its WebSocket stays wrapped for as long as it lives.
    const context = await browser.newContext({ ignoreHTTPSErrors: true })
    try {
      const own = await context.newPage()
      await own.addInitScript(exposeSendUnreadable)
      const sockets: string[] = []
      own.on('websocket', (socket) => void sockets.push(socket.url()))
      await open(own)
      const opened = sockets.length
      expect(await own.evaluate(() => window.sendUnreadable?.() ?? false)).toBe(true)
      await autoRetry(() => ended(own))
      expect(await own.evaluate(() => window.socketCloses?.at(-1))).deep.equal({
        code: 4002,
        reason: 'text/vnd.telefunc.refusal; kind=frames; cause=8',
      })
      // A channel told its end needs no other wire.
      await sleep(1_000)
      expect(sockets.length).toBe(opened)
    } finally {
      await context.close()
    }
  })
}

/**
 * The status the server answers Telefunc's WebSocket handshake to `pathname` with, from a page of `origin`, or
 * `'no answer'` where it ends the connection without one.
 */
function upgradeStatus(origin: string, pathname = '/_telefunc'): Promise<number | undefined | 'no answer'> {
  const url = new URL(`${pathname}?_telefunc=ws`, getServerUrl())
  return new Promise((resolve, reject) => {
    const req = (url.protocol === 'https:' ? httpsRequest : httpRequest)(url, {
      headers: {
        Connection: 'Upgrade',
        Upgrade: 'websocket',
        'Sec-WebSocket-Version': '13',
        'Sec-WebSocket-Key': randomBytes(16).toString('base64'),
        Origin: origin,
      },
    })
    req.on('upgrade', (res, socket) => {
      socket.destroy()
      resolve(res.statusCode)
    })
    req.on('response', (res) => {
      res.resume()
      resolve(res.statusCode)
    })
    req.on('error', (err) => {
      // Node's client names a connection that ended before any answer this way.
      if (err.message === 'socket hang up') resolve('no answer')
      else reject(err)
    })
    req.end()
  })
}

/**
 * The status the server answers a request written byte for byte with, for a request line or a `Host` no HTTP client
 * sends (`GET //_telefunc`, `Host: a b`); `head` holds the request line and the headers, without the blank line.
 * `'no answer'` where the server closes the connection without an answer, or sends nothing within 10 seconds.
 */
async function rawRequestStatus(head: string[]): Promise<number | 'no answer'> {
  const { hostname, port } = new URL(getServerUrl())
  const socket = connect(Number(port), hostname)
  try {
    await once(socket, 'connect')
    socket.write(`${head.join('\r\n')}\r\nConnection: close\r\n\r\n`)
    const first = await new Promise<Buffer | null>((resolve) => {
      socket.once('data', resolve)
      socket.once('close', () => resolve(null))
      socket.setTimeout(10_000, () => resolve(null))
    })
    return first ? Number(first.toString('latin1').split(' ')[1]) : 'no answer'
  } finally {
    socket.destroy()
  }
}

function newCDPSession() {
  // test-e2e's `page` is a proxy, and a CDP session needs the page itself.
  return page.context().newCDPSession(page.mainFrame().page())
}

/** In bytes per second each way, -1 for none. */
type NetworkConditions = { downloadThroughput: number; uploadThroughput: number }

/** Runs `run` with the page's link throttled as Chrome's DevTools throttle it, WebSockets included; lifted after, however `run` ends. */
async function withNetworkConditions<T>(conditions: NetworkConditions, run: () => Promise<T>): Promise<T> {
  const cdp = await newCDPSession()
  const emulate = ({ downloadThroughput, uploadThroughput }: NetworkConditions) =>
    cdp.send('Network.emulateNetworkConditions', { offline: false, latency: 0, downloadThroughput, uploadThroughput })
  try {
    await cdp.send('Network.enable')
    await emulate(conditions)
    return await run()
  } finally {
    // Detached even where lifting the throttle fails, as on a page that closed meanwhile.
    try {
      await emulate({ downloadThroughput: -1, uploadThroughput: -1 })
    } finally {
      await cdp.detach()
    }
  }
}

async function testCounter(currentValue = 0) {
  await autoRetry(
    async () => {
      expect(await page.locator('#hydrated').count()).toBe(1)
    },
    { timeout: 5 * 1000 },
  )
  const btn = page.locator('button', { hasText: 'Counter' })
  expect(await btn.textContent()).toBe(`Counter ${currentValue}`)
  await btn.click()
  expect(await btn.textContent()).toBe(`Counter ${currentValue + 1}`)
}

function testRunClassic(
  cmd: 'pnpm run dev' | 'pnpm run preview' | 'pnpm run prod',
  {
    skipAboutPage,
    skipViteEcosystemCi,
    tolerateError,
    additionalTimeout,
    testHmr,
    isVue,
  }: {
    skipAboutPage?: true
    skipViteEcosystemCi?: true
    testHmr?: false | string
    isVue?: true
    tolerateError?: NonNullable<Parameters<typeof run>[1]>['tolerateError']
    additionalTimeout?: number
  } = {},
) {
  const isDev = cmd === 'pnpm run dev'

  if (skipViteEcosystemCi && process.env.VITE_ECOSYSTEM_CI) {
    skip("SKIPPED: skipping this test from Vite's ecosystem CI, see https://github.com/vikejs/vike/pull/2220")
    return
  }

  run(cmd, { tolerateError, additionalTimeout })

  test('page content is rendered to HTML', async () => {
    const html = await fetchHtml('/')
    expect(html).toContain('<h1>Welcome</h1>')
  })

  test('page is rendered to the DOM and interactive', async () => {
    await page.goto(getServerUrl() + '/')
    await page.click('a[href="/"]')
    expect(await page.textContent('h1')).toBe('Welcome')
    await testCounter()
  })

  if (isDev && testHmr !== false) {
    test('HMR', async () => {
      await testCounter(1)
      const org = 'Welcome'
      const mod = 'Wilkommen'
      expect(await page.textContent('h1')).toBe(org)
      editFile(testHmr || `./pages/index/+Page.${isVue ? 'vue' : 'tsx'}`, (s) => s.replace(org, mod))
      await autoRetry(
        async () => {
          expect(await page.textContent('h1')).toBe(mod)
        },
        { timeout: 5000 },
      )
      // Vite's file watcher drops a change of a file within 50 ms of the one before, which a revert as soon as the edit
      // shows can be on a busy runner.
      await new Promise((resolve) => setTimeout(resolve, 500))
      editFileRevert()
      await autoRetry(
        async () => {
          expect(await page.textContent('h1')).toBe(org)
        },
        { timeout: 5000 },
      )
      await testCounter(2)
    })
  }

  if (!skipAboutPage) {
    test('about page', async () => {
      await page.click('a[href="/about"]')
      await autoRetry(async () => {
        expect(await page.textContent('h1')).toBe('About')
      })
      expect(await page.textContent('p')).toBe('Example of using Vike.')
      const html = await fetchHtml('/about')
      expect(html).toContain('<h1>About</h1>')
    })
  }
}

/** Run in the page: its event streams are read through a stream that stops at the first
 *  FIN event, `data: ` and the FIN frame's base64url, until
 *  `window.releaseTelefuncFin()`. Self-contained, as Playwright sends it to the page as
 *  source. */
function holdTelefuncFin() {
  const finEvent = 'data: AwAAAAAAAA\n'
  let release = () => {}
  const released = new Promise<void>((resolve) => (release = resolve))
  window.releaseTelefuncFin = release
  let finHeld = false
  const fetch = globalThis.fetch
  globalThis.fetch = async (input, init) => {
    const response = await fetch(input, init)
    const { body } = response
    if (body === null || !response.headers.get('Content-Type')?.includes('text/event-stream')) return response
    const decoder = new TextDecoder()
    let tail = '\n'
    const holdsFin = new TransformStream<Uint8Array, Uint8Array>({
      async transform(chunk, controller) {
        const text = tail + decoder.decode(chunk, { stream: true })
        tail = text.slice(-finEvent.length)
        if (!finHeld && text.includes(`\n${finEvent}`)) {
          finHeld = true
          window.holdsTelefuncFin = true
          window.telefuncFinHeld?.()
          await released
        }
        controller.enqueue(chunk)
      },
    })
    return new Response(body.pipeThrough(holdsFin), response)
  }
}
