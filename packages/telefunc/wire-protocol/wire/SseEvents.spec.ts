// The page's reader of the SSE event stream.

import { expect, test } from 'vitest'
import { SseEvents, encodeSseEvent } from './SseEvents.js'

test('reads events whose lines end in CRLF, one split between reads', () => {
  const frame = new Uint8Array([1, 2, 3, 4, 5])
  const crlf = new TextDecoder().decode(encodeSseEvent(frame)).replaceAll('\n', '\r\n')
  const events: Uint8Array[] = []
  const sse = new SseEvents()
  // The blank line that ends the event: its CR in one read, its LF in the next.
  const split = crlf.lastIndexOf('\r') + 1
  for (const part of [crlf.slice(0, split), crlf.slice(split), crlf])
    sse.push(new TextEncoder().encode(part), (event) => events.push(event))
  expect(events).toEqual([frame, frame])
})
