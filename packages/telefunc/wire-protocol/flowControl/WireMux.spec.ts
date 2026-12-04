// What a wire's mux hands an SSE event stream, which counts each frame by its event's bytes.

import { expect, test } from 'vitest'
import { WIRE_PIECE_MIN_BYTES } from '../constants.js'
import { WireMux } from './WireMux.js'
import { eventBytes, eventFrameBytes } from './PathEstimate.js'
import { encode } from '../wire/frame.js'
import { pieceRoute } from '../wire/fragments.js'
import { encodeSseEvent } from '../wire/SseEvents.js'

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

test('a frame whose event passes the room goes in a piece whose event fits the room', () => {
  const mux = eventsMux()
  const handing = mux.take(1, () => 3500, {
    turn: Number.POSITIVE_INFINITY,
    whole: Number.POSITIVE_INFINITY,
    pieces: true,
  })
  if (handing === null || handing.whole) throw new Error('expected a piece')
  const { unit, at, n } = handing
  const { route, routeSeq, kind } = pieceRoute(unit, null)
  const piece = encode.piece(route, routeSeq, kind, unit.byteLength, unit.subarray(at, at + n))
  // An event of 3500 bytes carries a piece of 2619 bytes, its 11-byte descriptor and 2608 bytes of the frame.
  expect(encodeSseEvent(piece).byteLength).toBe(3500)
  expect(n).toBe(2608)
})

test('what waits of a frame under way counts as the event of its rest', () => {
  const mux = eventsMux()
  mux.take(1, () => 3500, { turn: Number.POSITIVE_INFINITY, whole: Number.POSITIVE_INFINITY, pieces: true })
  // 392 bytes left: 8 + ceil(4 × 392 / 3).
  expect(mux.waitingBytes).toBe(531)
})

test('a turn at its floor, while another lane waits, still hands the smallest piece', () => {
  const mux = eventsMux()
  mux.push(encode.text(2, 'y'.repeat(2993), 1))
  const handing = mux.take(1, () => Number.POSITIVE_INFINITY, {
    turn: WIRE_PIECE_MIN_BYTES,
    whole: WIRE_PIECE_MIN_BYTES,
    pieces: true,
  })
  if (handing === null || handing.whole) throw new Error('expected a piece')
  expect(handing.n).toBe(WIRE_PIECE_MIN_BYTES)
})
