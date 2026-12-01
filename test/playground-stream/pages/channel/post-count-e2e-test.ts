export { testPostCount }

import { page, test, expect, getServerUrl } from '@brillout/test-e2e'
import { navigate } from '../../e2e-utils'
import type { NumberedRun } from './wire-messages'

declare global {
  interface Window {
    batchPosts?: number
  }
}

/** For `addInitScript`: `window.batchPosts` counts the page's SSE batch POSTs, neither an open of its event stream nor
 *  a streaming upload. */
function countBatchPosts() {
  window.batchPosts = 0
  const fetchPage = window.fetch
  window.fetch = (input, init) => {
    const url = new URL(input instanceof Request ? input.url : String(input), location.href)
    const open = new Headers(init?.headers).get('accept') === 'text/event-stream'
    if (url.searchParams.get('_telefunc') === 'sse' && !open && init?.body instanceof Blob) {
      window.batchPosts = (window.batchPosts ?? 0) + 1
    }
    return fetchPage(input, init)
  }
}

const KiB = 1024

// Each on a page of its own, over HTTP/1.1, where a page can't stream its upload. `posts`: the POSTs it took, its
// close's two and a heartbeat a second (`pingInterval` in +server.ts) among them, and one for a heartbeat that falls
// apart from the others.
const runs: { what: string; run: NumberedRun; idle: number; posts: number }[] = [
  {
    what: '100 small messages the page sends 5 ms apart',
    run: { from: 'page', count: 100, bytes: 16, every: 5 },
    idle: 0,
    posts: 6,
  },
  {
    what: '16 MiB the server sends',
    run: { from: 'server', count: 256, bytes: 64 * KiB, every: 0 },
    idle: 0,
    posts: 7,
  },
  {
    what: '64 MiB the server sends',
    run: { from: 'server', count: 1024, bytes: 64 * KiB, every: 0 },
    idle: 0,
    posts: 7,
  },
  { what: '16 MiB the page sends', run: { from: 'page', count: 256, bytes: 64 * KiB, every: 0 }, idle: 0, posts: 8 },
  {
    what: '5 KB the server sends every 100 ms for 3 s',
    run: { from: 'server', count: 30, bytes: 5_000, every: 100 },
    idle: 0,
    posts: 7,
  },
  { what: 'nothing for 3 s', run: { from: 'server', count: 0, bytes: 0, every: 0 }, idle: 3_000, posts: 6 },
]

function testPostCount() {
  for (const { what, run, idle, posts } of runs) {
    test(`channel: a channel over SSE batch POSTs that carries ${what}, then closes, gets all of it in order, in at most ${posts} POSTs`, async () => {
      const browser = page.context().browser()
      if (browser === null) throw new Error('no browser')
      const context = await browser.newContext()
      try {
        const own = await context.newPage()
        await own.addInitScript(countBatchPosts)
        await navigate(`${getServerUrl()}/channel`, undefined, own)
        const arrived = await own.evaluate(([run, idle]) => window.wirePosts?.(run, idle) ?? null, [run, idle] as const)
        expect(arrived).deep.equal({ text: 0, binary: run.count, inOrder: true, bytes: run.count * run.bytes })
        // At least the close's two.
        expect(await own.evaluate(() => window.batchPosts)).within(2, posts)
      } finally {
        await context.close()
      }
    })
  }
}
