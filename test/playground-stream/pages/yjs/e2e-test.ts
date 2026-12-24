export { testYjs }

import { page, test, expect, autoRetry, getServerUrl } from '@brillout/test-e2e'
import type { Page } from 'playwright-chromium'
import { defined, navigate, getResult } from '../../e2e-utils'

async function getPageResult<T = any>(target: Page): Promise<T> {
  const text = await target.textContent('#yjs-result')
  if (!text) throw new Error('Expected #yjs-result text')
  return JSON.parse(text)
}

function testYjs() {
  test('yjs: two tabs sync Y.Doc and Awareness, preserve awareness.doc === doc, and clear state on close()', async () => {
    const guid = `yjs-collab-${Date.now()}-${Math.random().toString(36).slice(2, 8)}`
    const urlA = `${getServerUrl()}/yjs?guid=${encodeURIComponent(guid)}&user=Alice&write=hello`
    const urlB = `${getServerUrl()}/yjs?guid=${encodeURIComponent(guid)}&user=Bob&write=${encodeURIComponent(' world')}`
    const pageB = await defined(page.context().browser(), 'the browser').newPage()
    try {
      await navigate(urlA)
      await navigate(urlB, undefined, pageB)
      await page.click('#test-yjs-join')
      expect(await page.isDisabled('#test-yjs-join')).toBe(true)
      await page.click('#test-yjs-join', { force: true })
      await pageB.click('#test-yjs-join')

      await autoRetry(async () => {
        const resA = await getResult('#yjs-result')
        const resB = await getPageResult(pageB)
        expect(resA.sameDoc).toBe(true)
        expect(resB.sameDoc).toBe(true)
        expect(resA.peers).deep.equal(['Alice', 'Bob'])
        expect(resB.peers).deep.equal(['Alice', 'Bob'])
      })

      await page.click('#test-yjs-write')
      await autoRetry(async () => {
        const resB = await getPageResult(pageB)
        expect(resB.text).toBe('hello')
        expect(resB.peers).deep.equal(['Alice (editing)', 'Bob'])
      })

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
        expect(resA.closed).toBe(true)
        expect(resB.peers).deep.equal(['Bob'])
        expect(await page.isDisabled('#test-yjs-join')).toBe(false)
      })

      await pageB.click('#test-yjs-leave')
    } finally {
      await pageB.close()
    }
  })

  test('yjs: readOnly(doc) streams server updates and ignores client writes', async () => {
    await navigate(`${getServerUrl()}/yjs`)
    await page.click('#test-yjs-readonly')
    await autoRetry(async () => {
      const result = await getResult('#yjs-result')
      expect(result.done).toBe(true)
      expect(result.initialText).toBe('initial')
      expect(result.serverText).toBe('initial server')
      expect(result.clientReceivedServerUpdate).toBe(true)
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
