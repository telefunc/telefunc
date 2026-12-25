// A sealed sender is the fence an SSE→WS upgrade rests on: what it holds goes ahead of its last frame, whatever the
// path's room, and as the stream asks for it.

import { expect, test } from 'vitest'
import { StreamSender } from './StreamSender.js'
import { PathEstimate } from '../flowControl/PathEstimate.js'
import { decode, encode } from './frame.js'
import { concat } from './envelope.js'
import { Fragments } from './fragments.js'
import { TAG } from './tags.js'
import { WIRE_SEND_AHEAD_MIN_BYTES } from '../constants.js'

test("a sealed sender hands every lane's frames past the path's room, as the stream asks, then its last frame", () => {
  const written: { tag: number; index: number; seq: number }[] = []
  const fragments = new Fragments()
  let streamAsks = true
  const sender = new StreamSender({
    path: new PathEstimate(),
    write: (frame, slice) => {
      let decoded = decode(slice === undefined ? frame : concat(frame, slice))
      if (decoded.tag === TAG.PIECE) {
        const assembled = fragments.add(decoded, decoded.piece)
        if (assembled === null) return true
        decoded = decode(assembled.frame)
      }
      written.push({
        tag: decoded.tag,
        index: 'index' in decoded ? decoded.index : 0,
        seq: 'seq' in decoded ? decoded.seq : 0,
      })
      return true
    },
    flush: () => streamAsks,
    unitBytes: (bytes) => bytes,
    frameBytes: (size) => size,
    pingInterval: () => 5_000,
    rider: () => null,
    asking: true,
    onTaken: () => {},
    // The task ends as soon as the frame went: the stream takes it.
    touchTaskEnd: () => sender.endTask(),
  })
  const text = (ix: number, seq: number) => encode.text(ix, `"${'x'.repeat(WIRE_SEND_AHEAD_MIN_BYTES / 8)}"`, seq)
  // Two channels' frames, five times what the unmeasured path lets go before a receipt: the rest waits for room.
  for (let seq = 1; seq <= 20; seq++) {
    sender.send(text(0, seq))
    sender.send(text(1, seq))
  }
  const dataOf = (ix: number) => written.filter((frame) => frame.index === ix && frame.tag === TAG.TEXT)
  expect(dataOf(0).length + dataOf(1).length).toBeLessThan(10)

  // The stream stops asking as it takes a PING: nothing goes from then on, the last frame included.
  streamAsks = false
  sender.send(encode.ping())
  let sealed = false
  const before = written.length
  sender.seal(encode.fin(), () => (sealed = true))
  expect(written.length).toBe(before)
  expect(sealed).toBe(false)

  streamAsks = true
  sender.asks()
  expect(sealed).toBe(true)
  expect(written.at(-1)?.tag).toBe(TAG.FIN)
  const all = Array.from({ length: 20 }, (_, i) => i + 1)
  expect(dataOf(0).map(({ seq }) => seq)).toEqual(all)
  expect(dataOf(1).map(({ seq }) => seq)).toEqual(all)
})
