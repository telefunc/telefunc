// What a wire's mux hands an SSE event stream, which counts each frame by its event's bytes.

import { expect, test } from 'vitest'
import { WireMux } from './WireMux.js'
import { eventBytes, eventFrameBytes } from './PathEstimate.js'
import { encode } from '../wire/frame.js'

/** A mux of SSE events holding one 3000-byte frame of channel 1, an event of 4008 bytes. */
function eventsMux() {
  const mux = new WireMux({
    frameOf: (frame: Uint8Array<ArrayBuffer>) => frame,
    sizeOf: eventBytes,
    bytesIn: eventFrameBytes,
  })
  mux.push(encode.text(1, 'x'.repeat(2993), 1))
  return mux
}

test("a frame whose event passes the room goes in a piece of the room's event", () => {
  const mux = eventsMux()
  const handing = mux.take(1, () => 3500, {
    turn: Number.POSITIVE_INFINITY,
    whole: Number.POSITIVE_INFINITY,
    pieces: true,
  })
  // An event of 3500 bytes carries 2619 bytes of a frame: 8 + ceil(4 × 2619 / 3) = 3500.
  expect(handing).toMatchObject({ whole: false, at: 0, n: 2619 })
})

test('what waits of a frame under way counts as the event of its rest', () => {
  const mux = eventsMux()
  mux.take(1, () => 3500, { turn: Number.POSITIVE_INFINITY, whole: Number.POSITIVE_INFINITY, pieces: true })
  // 381 bytes left: 8 + ceil(4 × 381 / 3).
  expect(mux.waitingBytes).toBe(516)
})
