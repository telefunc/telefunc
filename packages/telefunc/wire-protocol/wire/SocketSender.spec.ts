// What one WebSocket's sender hands its socket, message by message.

import { expect, onTestFinished, test, vi } from 'vitest'
import { WIRE_GATHER_BYTES, WIRE_SEND_AHEAD_MIN_BYTES } from '../constants.js'
import { Ingress, countsFrontier } from '../flowControl/PathEstimate.js'
import { decode, encode, isOneFrame, messageFrames } from './frame.js'
import { Fragments } from './fragments.js'
import { HEADER } from './header.js'
import { SocketSender } from './SocketSender.js'
import { TAG } from './tags.js'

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

test('a frame under way in pieces waits while the socket has no copy room, and finishes once it has', () => {
  const messages: Uint8Array<ArrayBuffer>[] = []
  const copied: number[] = []
  let copyRoom = 1_500
  const sender = new SocketSender({
    socket: { send: (message) => messages.push(message) },
    owner: { onRoom: () => {}, copyRoom: () => copyRoom, copied: (bytes) => copied.push(bytes) },
    pingInterval: 5_000,
    gathersData: true,
  })
  sender.path.handed(WIRE_SEND_AHEAD_MIN_BYTES - 2_000)
  const frame = encode.binary(1, new Uint8Array(48_000 - HEADER).fill(7), 1)
  sender.send(frame)
  expect(copied).toEqual([1_500])
  // The peer read all that went: the path has room for the rest, the socket none for its copies.
  copyRoom = 0
  sender.receipt({ frontier: sender.path.flight, timing: null, rows: [] }, performance.now())
  expect(copied).toEqual([1_500])
  copyRoom = 1024 * 1024
  sender.receipt({ frontier: sender.path.flight, timing: null, rows: [] }, performance.now())
  const fragments = new Fragments()
  const assembled = messages
    .flatMap((message) => (isOneFrame(message) ? [message] : [...messageFrames(message)]))
    .map((raw) => decode(raw))
    .flatMap((piece) => (piece.tag === TAG.PIECE ? [fragments.add(piece, piece.piece)] : []))
  expect(assembled.at(-1)?.frame).toEqual(frame)
  expect(copied.reduce((sum, bytes) => sum + bytes, 0)).toBe(frame.byteLength + 11 * copied.length)
})

test('two frames that go in pieces on a slow link, a turn at its floor, both arrive', async () => {
  vi.useFakeTimers({ now: 0, toFake: ['Date', 'performance', 'setTimeout', 'clearTimeout'] })
  onTestFinished(() => void vi.useRealTimers())
  // A link of 50 bytes per ms and 50 ms each way: a turn's 20 ms carry less than the smallest piece.
  const rate = 50
  const oneWay = 50
  let free = 0
  const ingress = new Ingress({
    sendReceipt: (frame) => {
      const receipt = decode(frame)
      if (receipt.tag !== TAG.RECEIPT) throw new Error('no RECEIPT')
      setTimeout(() => sender.receipt(receipt, performance.now()), oneWay)
    },
  })
  const fragments = new Fragments()
  const received: Uint8Array[] = []
  const read = (message: Uint8Array<ArrayBuffer>) => {
    ingress.arrived(performance.now())
    for (const raw of isOneFrame(message) ? [message] : messageFrames(message)) {
      if (countsFrontier(raw)) ingress.counted(raw.byteLength)
      const frame = decode(raw)
      if (frame.tag === TAG.RECEIPT_REQ) ingress.marked(frame.mark, frame.demand !== null)
      if (frame.tag === TAG.BINARY) received.push(raw)
      if (frame.tag !== TAG.PIECE) continue
      const assembled = fragments.add(frame, frame.piece)
      if (assembled !== null) received.push(assembled.frame)
    }
  }
  const sender: SocketSender = new SocketSender({
    socket: {
      send: (message) => {
        free = Math.max(free, performance.now()) + message.byteLength / rate
        setTimeout(() => read(message), free + oneWay - performance.now())
      },
    },
    owner: { onRoom: () => {} },
    pingInterval: 5_000,
    gathersData: true,
  })
  const first = encode.binary(1, new Uint8Array(512 * 1024).fill(1), 1)
  const second = encode.binary(2, new Uint8Array(512 * 1024).fill(2), 1)
  sender.send(first)
  sender.send(second)
  await vi.advanceTimersByTimeAsync(60_000)
  expect(received.filter((frame) => frame[0] === TAG.BINARY)).toEqual([first, second])
  expect(sender.waitingBytes).toBe(0)
})
