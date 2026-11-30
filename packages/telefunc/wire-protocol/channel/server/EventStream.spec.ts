import { expect, test } from 'vitest'

import { assert } from '../../../utils/assert.js'
import { encode } from '../../wire/frame.js'
import { SseEvents } from '../../wire/SseEvents.js'
import { TAG } from '../../wire/tags.js'
import { EventStream } from './EventStream.js'

/** An event stream whose page took its opening comment and asks for more: its next push fills it. */
async function openStream() {
  const es = new EventStream({ useNodeStream: false, flushThrottleMs: 0, onCancel: () => {} })
  const { readable } = es.stream
  assert(readable instanceof ReadableStream)
  const reader = readable.getReader()
  await reader.read()
  await Promise.resolve()
  const decoder = new SseEvents()
  const tags: number[] = []
  /** Reads the events the stream holds or is handed as the page reads, `count` of them. */
  async function readEvents(count: number) {
    while (tags.length < count) {
      const { value } = await reader.read()
      assert(value !== undefined)
      decoder.push(value, (event) => tags.push(event[0]!))
    }
    return tags
  }
  return { es, readEvents }
}

test("a publish's body that waits keeps its channel's frames behind it, whatever goes at once meanwhile", async () => {
  const { es, readEvents } = await openStream()
  es.send(encode.publishTo(7, 1))
  es.send(encode.publish('"x"', { seq: 1, timestamp: 0 }))
  es.send(encode.pong())
  es.send(encode.text(9, '"y"', 1))
  expect(es.waitsIn(7)).toBe(true)
  es.send(encode.close(7, 0, 2))

  const tags = await readEvents(5)
  expect(tags).toEqual([TAG.PUBLISH_TO, TAG.PONG, TAG.TEXT, TAG.PUBLISH, TAG.CLOSE])
  expect(es.waitsIn(7)).toBe(false)
})

test.each([
  ['TEXT', encode.text(7, `"${'x'.repeat(100_000)}"`, 1)],
  ['BINARY', encode.binary(7, new Uint8Array(100_000), 1)],
])("a channel's %s body sent in many chunks ends its head", async (_, body) => {
  const { es, readEvents } = await openStream()
  es.send(encode.publishTo(7, 1))
  es.send(body)
  expect(es.waitsIn(7)).toBe(true)

  await readEvents(2)
  expect(es.waitsIn(7)).toBe(false)
})
