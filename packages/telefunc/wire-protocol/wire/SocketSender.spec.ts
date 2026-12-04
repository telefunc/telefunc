// What one WebSocket's sender hands its socket, message by message.

import { expect, test } from 'vitest'
import { WIRE_GATHER_BYTES, WIRE_SEND_AHEAD_MIN_BYTES } from '../constants.js'
import { encode } from './frame.js'
import { HEADER } from './header.js'
import { SocketSender } from './SocketSender.js'

test('a frame of the gather size goes alone, the receipts carried before and after it in messages of their own', async () => {
  const messages: Uint8Array<ArrayBuffer>[] = []
  const sender = new SocketSender({
    socket: { send: (message) => messages.push(message) },
    owner: { onRoom: () => {} },
    pingInterval: 5_000,
    gathersData: true,
  })
  // A mark just went: none goes behind the frame to hand it before the task ends.
  sender.path.mark(performance.now())
  const before = encode.receipt({ frontier: 0, timing: null, rows: [] })
  const after = encode.receipt({ frontier: 0, timing: null, rows: [{ ix: 1, lastSeq: 0, byteLimit: 1, msgLimit: 1 }] })
  const data = encode.binary(1, new Uint8Array(WIRE_GATHER_BYTES - HEADER), 1)
  sender.carry(() => before)
  sender.send(data)
  sender.carry(() => after)
  await Promise.resolve()
  expect(messages).toEqual([before, data, after])
  expect(messages[1]).toBe(data)
})

test('a frame the room cuts into pieces keeps the copies they leave within the copy room', () => {
  const copied: number[] = []
  const sender = new SocketSender({
    socket: { send: () => {} },
    owner: { onRoom: () => {}, copyRoom: () => 1_500, copied: (bytes) => copied.push(bytes) },
    pingInterval: 5_000,
    gathersData: true,
  })
  // 2 kB of the cold window left, for a 5 kB frame, far smaller than one that goes whole.
  sender.path.handed(WIRE_SEND_AHEAD_MIN_BYTES - 2_000)
  sender.send(encode.binary(1, new Uint8Array(5_000 - HEADER), 1))
  // A piece of 1500 bytes: its 11-byte descriptor and 1489 bytes of the frame.
  expect(copied).toEqual([1_500])
})
