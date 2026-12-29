export { testYjs, testYjsLostConnection }

import { page, test, expect, expectLog, autoRetry, getServerUrl } from '@brillout/test-e2e'
import type { Page } from 'playwright-chromium'
import { cutWire } from '../../control'
import { defined, navigate, getResult } from '../../e2e-utils'

async function getPageResult<T = any>(target: Page): Promise<T> {
  const text = await target.textContent('#yjs-result')
  if (!text) throw new Error('Expected #yjs-result text')
  return JSON.parse(text)
}

function testYjs() {
  test('yjs: two tabs sync a Y.Doc and who has it open, an edit too large is undone, and close() takes the user offline', async () => {
    const guid = `yjs-collab-${Date.now()}-${Math.random().toString(36).slice(2, 8)}`
    const urlA = `${getServerUrl()}/yjs?guid=${encodeURIComponent(guid)}&user=Alice&write=hello`
    const urlB = `${getServerUrl()}/yjs?guid=${encodeURIComponent(guid)}&user=Bob&write=${encodeURIComponent(' world')}`
    const pageB = await defined(page.context().browser(), 'the browser').newPage()
    try {
      await navigate(urlA)
      await navigate(urlB, undefined, pageB)
      await page.click('#test-yjs-join')
      await pageB.click('#test-yjs-join')

      await autoRetry(async () => {
        const resA = await getResult('#yjs-result')
        const resB = await getPageResult(pageB)
        expect(resA.peers).deep.equal(['Bob'])
        expect(resB.peers).deep.equal(['Alice'])
      })

      await page.click('#test-yjs-write')
      await autoRetry(async () => {
        const resB = await getPageResult(pageB)
        expect(resB.text).toBe('hello')
        expect(resB.peers).deep.equal(['Alice at 5'])
      })
      expectLog('Channel message too large', { filter: (log) => log.logSource === 'Browser Error' })

      await pageB.click('#test-yjs-write')
      await autoRetry(async () => {
        const resA = await getResult('#yjs-result')
        const resB = await getPageResult(pageB)
        expect(resA.text).toBe('hello world')
        expect(resB.text).toBe('hello world')
      })

      await page.click('#test-yjs-leave')
      await autoRetry(async () => {
        const resA = await getResult('#yjs-result')
        const resB = await getPageResult(pageB)
        expect(resA.isClosed).toBe(true)
        expect(resA.events).deep.equal([null])
        expect(resB.peers).deep.equal([])
      })

      await pageB.click('#test-yjs-leave')
    } finally {
      await pageB.close()
    }
  })

  test('yjs: a page that never joined sees the carets, also of one who joined again, and shows one from when it joins until it leaves', async () => {
    await navigate(`${getServerUrl()}/yjs`)
    await page.click('#test-yjs-watch')
    await autoRetry(async () => {
      const result = await getResult('#yjs-result')
      expect(result.done).toBe(true)
      expect(result.countWatched).toBe(1)
      expect(result.stillWatching).deep.equal(['Alice'])
    })
  })

  test('yjs: a page gets the changes of a doc without Doc.allow(), and its own are undone', async () => {
    await navigate(`${getServerUrl()}/yjs`)
    await page.click('#test-yjs-readonly')
    await autoRetry(async () => {
      const result = await getResult('#yjs-result')
      expect(result.done).toBe(true)
      expect(result.initialText).toBe('initial')
      expect(result.serverText).toBe('initial server')
      expect(result.pageText).toBe('initial server')
    })
  })

  test('yjs: a refused change is undone and the next allowed one arrives, and a doc closes once its page may not read it', async () => {
    await navigate(`${getServerUrl()}/yjs`)
    await page.click('#test-yjs-revoke')
    await autoRetry(async () => {
      const result = await getResult('#yjs-result')
      expect(result.done).toBe(true)
      expect(result.textAfterRefusal).toBe('allowed')
      expect(result.errors).toBe(1)
      expect(result.serverText).toBe('allowed again')
      expect(result.readerText).toBe('')
      expect(result.abortValue).toBe('removed')
    })
  })

  test('yjs: a stored doc holds what was written before it was closed, and closes on the page once it is deleted', async () => {
    await navigate(`${getServerUrl()}/yjs`)
    await page.click('#test-yjs-stored')
    await autoRetry(async () => {
      const result = await getResult('#yjs-result')
      expect(result.done).toBe(true)
      expect(result.reopenedText).toBe('Milk')
      expect(result.closes).deep.equal([null])
      expect(result.isStored).toBe(false)
    })
  })

  test('yjs: an undo on the whole doc and queued updates flush before immediate close()', async () => {
    await navigate(`${getServerUrl()}/yjs`)
    await page.click('#test-yjs-flush-close')
    await autoRetry(async () => {
      const result = await getResult('#yjs-result')
      expect(result.done).toBe(true)
      expect(result.entries).deep.equal({ k1: 'v1', k2: 'v2', k3: 'v3' })
    })
  })
}

/** Needs a short `reconnectTimeout`. */
function testYjsLostConnection() {
  test('yjs: a page that was offline for too long opens the doc again: the same object, with what was written meanwhile', async () => {
    const url = `${getServerUrl()}/yjs?guid=yjs-lost-${Date.now()}`
    const pageB = await defined(page.context().browser(), 'the browser').newPage()
    try {
      await navigate(`${url}&user=Alice&write=${encodeURIComponent('milk ')}`)
      await navigate(`${url}&user=Bob&write=${encodeURIComponent('eggs ')}`, undefined, pageB)
      await page.click('#test-yjs-join')
      await pageB.click('#test-yjs-join')
      await autoRetry(async () => {
        const { peers, isConnected } = await getResult('#yjs-result')
        expect(peers).deep.equal(['Bob'])
        expect(isConnected).toBe(true)
      })
      await page.click('#test-yjs-write')
      await autoRetry(async () => expect((await getPageResult(pageB)).text).toBe('milk '))

      await page.context().setOffline(true)
      await cutWire()
      await page.click('#test-yjs-write')
      await autoRetry(async () => {
        const { events, isConnected, isClosed, peers, keepsAwareness } = await getResult('#yjs-result')
        expect(events).deep.equal(['disconnected', 'NetworkError'])
        expect(isConnected).toBe(false)
        expect(isClosed).toBe(true)
        expect(peers).deep.equal([])
        expect(keepsAwareness).toBe(true)
      })
      await autoRetry(async () => expect((await getPageResult(pageB)).peers).deep.equal([]))
      await pageB.click('#test-yjs-write')

      await page.context().setOffline(false)
      await page.click('#test-yjs-join')
      await autoRetry(async () => {
        const [a, b] = [await getResult('#yjs-result'), await getPageResult(pageB)]
        expect(a.isSame).toBe(true)
        expect(a.isConnected).toBe(true)
        expect(a.isClosed).toBe(false)
        for (const { text } of [a, b]) expect([...text.matchAll(/milk|eggs/g)].sort().join()).toBe('eggs,milk,milk')
        expect(a.peers).deep.equal(['Bob at 10'])
        expect(b.peers).deep.equal(['Alice'])
        expect(a.text).toBe(b.text)
      })
      await page.click('#test-yjs-leave')
      await autoRetry(async () => {
        const { events, isClosed } = await getResult('#yjs-result')
        expect(events).deep.equal(['disconnected', 'NetworkError', null])
        expect(isClosed).toBe(true)
      })
      await pageB.click('#test-yjs-leave')
    } finally {
      await page.context().setOffline(false)
      await pageB.close()
    }
  })
}
