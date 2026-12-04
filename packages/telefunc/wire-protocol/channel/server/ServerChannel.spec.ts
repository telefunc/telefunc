// What a server channel refuses to send before it takes a seq or joins the replay.

import { expect, test } from 'vitest'
import { ServerChannel } from './ServerChannel.js'
import { WIRE_MAX_RAW_FRAME_BYTES } from '../../constants.js'

test('a message whose frame passes what a page reads throws, lossy or not, and one that fits goes on', () => {
  const channel = new ServerChannel()
  // A message's frame adds its 7 bytes of header. Text gains its 2 JSON quotes.
  const tooLarge = new Uint8Array(WIRE_MAX_RAW_FRAME_BYTES - 6)
  const message = `Channel message too large: ${WIRE_MAX_RAW_FRAME_BYTES + 1} bytes encoded`
  expect(() => channel.sendBinary(tooLarge)).toThrow(message)
  expect(() => channel.sendBinary(tooLarge, { lossy: true })).toThrow(message)
  expect(() => channel.send('x'.repeat(WIRE_MAX_RAW_FRAME_BYTES - 8))).toThrow(message)
  expect(() => channel.sendBinary(new Uint8Array(WIRE_MAX_RAW_FRAME_BYTES - 7))).not.toThrow()
  expect(() => channel.send('x'.repeat(WIRE_MAX_RAW_FRAME_BYTES - 9))).not.toThrow()
})
