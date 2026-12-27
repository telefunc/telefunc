export { testUploadRefusal, cardOf }
export type { UploadRefused }

import { page, test, expect, autoRetry, getServerUrl } from '@brillout/test-e2e'
import { navigate } from '../../e2e-utils'
import { serverState } from '../../control'
import { WIRE_MAX_RAW_FRAME_BYTES } from '../../../../packages/telefunc/wire-protocol/constants'
import { TAG } from '../../../../packages/telefunc/wire-protocol/wire/tags'
import type { NumberedRun } from './wire-messages'

type UploadRefused = {
  refused: { channelId: string; close: string }
  kept: { channelId: string; sent: number; close: string }
}

/** The card's state on `target`, the page of the row's own. */
async function cardOf(target: typeof page): Promise<UploadRefused | null> {
  const text = await target.textContent('#wire-state')
  if (text === null) throw new Error('no #wire-state')
  const state: { uploadRefused: UploadRefused | null } = JSON.parse(text)
  return state.uploadRefused
}

/** The bytes of the wire that the page's fetch wrapper needs: the upload is records, each a u32 BE length and then
 *  its bytes, and a frame is `[u8 tag][u16 LE channel][u32 LE seq][payload]`. */
const WIRE = { textTag: TAG.TEXT, closeTag: TAG.CLOSE, maxFrameBytes: WIRE_MAX_RAW_FRAME_BYTES }

type Injection = { uploads: number; injected: boolean }
declare global {
  interface Window {
    uploadInjection?: Injection
  }
}

/** In the page: each streaming upload gets, after the record of the text `"refused"`, the length of a frame over the
 *  server's limit and that frame's header, as a page that breaks the rule would send it. `window.uploadInjection`
 *  counts the uploads and says whether the frame went. */
function injectOverLimitFrame(wire: typeof WIRE) {
  const injection: Injection = { uploads: 0, injected: false }
  window.uploadInjection = injection
  const fetchPage = window.fetch
  window.fetch = (input, init) => {
    const body = init?.body
    if (!(body instanceof ReadableStream)) return fetchPage(input, init)
    injection.uploads++
    // A chunk holds a pass's records and may end inside one: its start waits here for its end.
    let held = new Uint8Array(0)
    const injecting = new TransformStream<Uint8Array, Uint8Array>({
      transform(chunk, controller) {
        if (injection.injected) return controller.enqueue(chunk)
        const bytes = new Uint8Array(held.byteLength + chunk.byteLength)
        bytes.set(held)
        bytes.set(chunk, held.byteLength)
        const view = new DataView(bytes.buffer)
        let at = 0
        while (at + 4 <= bytes.byteLength && at + 4 + view.getUint32(at) <= bytes.byteLength) {
          const frame = bytes.subarray(at + 4, at + 4 + view.getUint32(at))
          at += 4 + frame.byteLength
          if (frame[0] !== wire.textTag || frame.byteLength < 7) continue
          if (!new TextDecoder().decode(frame.subarray(7)).includes(JSON.stringify('refused'))) continue
          const frameView = new DataView(frame.buffer, frame.byteOffset, frame.byteLength)
          const record = new Uint8Array(4 + 7)
          const recordView = new DataView(record.buffer)
          recordView.setUint32(0, wire.maxFrameBytes + 1)
          record[4] = wire.closeTag
          recordView.setUint16(5, frameView.getUint16(1, true), true)
          recordView.setUint32(7, frameView.getUint32(3, true) + 1, true)
          controller.enqueue(bytes.slice(0, at))
          controller.enqueue(record)
          if (at < bytes.byteLength) controller.enqueue(bytes.slice(at))
          injection.injected = true
          return
        }
        if (at > 0) controller.enqueue(bytes.slice(0, at))
        held = bytes.slice(at)
      },
    })
    return fetchPage(input, { ...init, body: body.pipeThrough(injecting) })
  }
}

/** For `addInitScript`: each streaming upload goes as its body's text, `[object ReadableStream]`, as a browser that
 *  streams no upload sends it, such as Firefox 161. */
function sendUploadsAsText() {
  const fetchPage = window.fetch
  window.fetch = (input, init) => {
    const body = init?.body
    if (!(body instanceof ReadableStream)) return fetchPage(input, init)
    return fetchPage(input, { ...init, body: String(body) })
  }
}

/** Docker lanes only: there the browser reaches the server over HTTP/2, the only way Chromium streams an upload. */
function testUploadRefusal() {
  test("channel: over HTTP/2, a frame of one channel's over the server's limit on the page's streaming upload ends that channel with the server's reason, and the other channel's messages each arrive once", async () => {
    const browser = page.context().browser()
    if (browser === null) throw new Error('no browser')
    // A page of its own: its fetch stays wrapped for as long as it lives.
    const context = await browser.newContext({ ignoreHTTPSErrors: true })
    try {
      const own = await context.newPage()
      await own.addInitScript(injectOverLimitFrame, WIRE)
      await navigate(`${getServerUrl()}/channel`, undefined, own)
      await own.click('#wire-upload-refused-open')
      await autoRetry(async () => {
        const uploadRefused = await cardOf(own)
        expect(uploadRefused?.kept.close).toBe('open')
      })
      await own.click('#wire-upload-refused-send-kept')
      await own.click('#wire-upload-refused-send-refused')
      await own.click('#wire-upload-refused-send-kept')
      await autoRetry(async () => {
        const uploadRefused = await cardOf(own)
        expect(uploadRefused?.refused.close).toBe(
          "Channel closed: the server refused what the page sent on it: A frame is over the server's frame limit.",
        )
      })
      await own.click('#wire-upload-refused-send-kept')
      await autoRetry(async () => {
        const uploadRefused = await cardOf(own)
        if (uploadRefused === null) throw new Error('no channels')
        expect(uploadRefused.kept).deep.equal({ channelId: uploadRefused.kept.channelId, sent: 3, close: 'open' })
        const ss = await serverState()
        expect(JSON.parse(ss[`wireUpload_${uploadRefused.kept.channelId}`] ?? 'null')).deep.equal({
          text: 3,
          binary: 0,
          inOrder: true,
        })
      })
      // The frame went on a streaming upload, which the page took: not on a batch POST.
      const injection = await own.evaluate(() => window.uploadInjection)
      expect(injection?.injected).toBe(true)
    } finally {
      await context.close()
    }
  })

  test('channel: over HTTPS, a page whose browser streams no upload keeps its connection as the server refuses the upload, and a channel delivers both ways', async () => {
    const browser = page.context().browser()
    if (browser === null) throw new Error('no browser')
    const context = await browser.newContext({ ignoreHTTPSErrors: true })
    try {
      const own = await context.newPage()
      await own.addInitScript(sendUploadsAsText)
      const answers: string[] = []
      own.on('response', (response) => {
        const request = response.request()
        if (request.headers().accept === 'text/event-stream') answers.push(`open ${response.status()}`)
        if (request.postData() === '[object ReadableStream]') answers.push(`upload ${response.status()}`)
      })
      await navigate(`${getServerUrl()}/channel`, undefined, own)
      await own.click('#wire-upload-refused-open')
      await autoRetry(() => expect(answers).toContain('upload 400'))
      await autoRetry(async () => {
        const uploadRefused = await cardOf(own)
        expect(uploadRefused?.kept.close).toBe('open')
      })
      // The server answers the page's messages with what arrived.
      const run: NumberedRun = { from: 'page', count: 100, bytes: 16, every: 5 }
      const arrived = await own.evaluate((run) => window.wirePosts?.(run, 0), run)
      expect(arrived).deep.equal({ text: 0, binary: 100, inOrder: true, bytes: 1_600 })
      // One open: the page never reconnected.
      expect(answers.sort()).deep.equal(['open 200', 'upload 400'])
    } finally {
      await context.close()
    }
  })
}
