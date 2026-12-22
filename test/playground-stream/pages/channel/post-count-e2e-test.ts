export { testPostCount }

import { page, test, expect, getServerUrl } from '@brillout/test-e2e'
import { navigate } from '../../e2e-utils'
import { TAG } from '../../../../packages/telefunc/wire-protocol/wire/tags'
import type { NumberedRun } from './wire-messages'
import type { LaneView } from '../../lane'

declare global {
  interface Window {
    batchPostTags?: Promise<number[]>[]
    closeDonePosted?: Promise<void>
  }
}

/** For `addInitScript`: `window.batchPostTags` reads the frame tags of each of the page's SSE batch POSTs, neither an
 *  open of its event stream nor a streaming upload, from its body's `u32` metadata length, then each frame's `u32`
 *  length and its tag; `window.closeDonePosted` resolves once one carries `closeDone`. */
function countBatchPosts(closeDone: number) {
  window.batchPostTags = []
  let posted = () => {}
  window.closeDonePosted = new Promise((resolve) => (posted = resolve))
  const fetchPage = window.fetch
  window.fetch = (input, init) => {
    const url = new URL(input instanceof Request ? input.url : String(input), location.href)
    const open = new Headers(init?.headers).get('accept') === 'text/event-stream'
    if (url.searchParams.get('_telefunc') === 'sse' && !open && init?.body instanceof Blob) {
      const tags = init.body.arrayBuffer().then((body) => {
        const view = new DataView(body)
        const tags: number[] = []
        for (let at = 4 + view.getUint32(0); at < body.byteLength; at += 4 + view.getUint32(at))
          tags.push(view.getUint8(at + 4))
        if (tags.includes(closeDone)) posted()
        return tags
      })
      window.batchPostTags?.push(tags)
    }
    return fetchPage(input, init)
  }
}

/** What an idle channel's POSTs may carry: its heartbeats and its close. */
const IDLE_TAGS: number[] = [TAG.PING, TAG.CLOSE, TAG.CLOSE_DONE]

const KiB = 1024

// Each on a page of its own, over HTTP/1.1, where a page can't stream its upload. `posts`: the POSTs it took, its
// close's two and a heartbeat a second (`pingInterval` in +server.ts) among them, and one for a heartbeat that falls
// apart from the others.
// `postsOnCloudflare`: there `maxMemory`, 64 MiB, holds less of a large download, and the page grants room more often.
const runs: { what: string; run: NumberedRun; idle: number; posts: number; postsOnCloudflare?: number }[] = [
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
    // 8 and 9 on local workerd; 6 with a `maxMemory` of 1 GiB.
    postsOnCloudflare: 10,
  },
  // A slow runner's yields (`FC_PAGE_YIELD_BYTES`) split the upload across a POST more.
  { what: '16 MiB the page sends', run: { from: 'page', count: 256, bytes: 64 * KiB, every: 0 }, idle: 0, posts: 10 },
  {
    what: '5 KB the server sends every 100 ms for 3 s',
    run: { from: 'server', count: 30, bytes: 5_000, every: 100 },
    idle: 0,
    posts: 7,
  },
  { what: 'nothing for 3 s', run: { from: 'server', count: 0, bytes: 0, every: 0 }, idle: 3_000, posts: 6 },
]

function testPostCount(lane: LaneView) {
  for (const entry of runs) {
    const { what, run, idle } = entry
    const posts = (lane.runtime === 'cloudflare' ? entry.postsOnCloudflare : undefined) ?? entry.posts
    test(`channel: a channel over SSE batch POSTs that carries ${what}, then closes, gets all of it in order, in at most ${posts} POSTs`, async () => {
      const browser = page.context().browser()
      if (browser === null) throw new Error('no browser')
      const context = await browser.newContext()
      try {
        const own = await context.newPage()
        await own.addInitScript(countBatchPosts, TAG.CLOSE_DONE)
        await navigate(`${getServerUrl()}/channel`, undefined, own)
        const arrived = await own.evaluate(([run, idle]) => window.wirePosts?.(run, idle) ?? null, [run, idle] as const)
        expect(arrived).deep.equal({ text: 0, binary: run.count, inOrder: true, bytes: run.count * run.bytes })
        // The close's verdict, the page's CLOSE_DONE, is queued as `close()` resolves: its POST ends the count.
        const tags = await own.evaluate(async () => {
          await window.closeDonePosted
          return Promise.all(window.batchPostTags ?? [])
        })
        // At least the close's two.
        expect(tags.length).within(2, posts, `the POSTs' frame tags: ${JSON.stringify(tags)}`)
        // A RECEIPT rides what the page sends: it takes no POST of its own. On a download it has nothing to ride.
        if (run.from === 'page') {
          expect(
            tags.filter((frameTags) => frameTags.length > 0 && frameTags.every((tag) => tag === TAG.RECEIPT)),
          ).deep.equal([])
        }
        if (run.count === 0) expect(tags.flat().filter((tag) => !IDLE_TAGS.includes(tag))).deep.equal([])
      } finally {
        await context.close()
      }
    })
  }
}
