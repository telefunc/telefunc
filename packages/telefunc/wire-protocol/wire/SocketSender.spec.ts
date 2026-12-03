// What one WebSocket's sender hands its socket, message by message.

import { expect, test } from 'vitest'
import { WIRE_GATHER_BYTES } from '../constants.js'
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
