// How a wire's sender counts its channels' lossy values against its path, on a controlled clock.

import { afterEach, beforeEach, expect, test, vi } from 'vitest'
import { WireSender } from './WireSender.js'
import type { ServerTransport } from './ChannelMux.js'
import { CHANNEL_TRANSPORT, WIRE_SEND_AHEAD_MIN_BYTES } from '../../constants.js'
import { decode } from '../../wire/frame.js'
import { TAG } from '../../wire/tags.js'
import { PathEstimate } from '../../flowControl/PathEstimate.js'

beforeEach(() => vi.useFakeTimers({ now: 8, toFake: ['Date', 'performance', 'setTimeout', 'clearTimeout'] }))
afterEach(() => vi.useRealTimers())

/** A sender on a WebSocket, or on SSE, whose path carries 8 KiB/ms: a send-ahead read in 8 ms, its receipt back at
 *  once. */
function senderOn(wholeMessages: boolean): WireSender {
  const common = { getConnId: () => null, sendNow() {}, bufferedAmount: () => 0, close() {} }
  const transport: ServerTransport<unknown> = wholeMessages
    ? { ...common, type: CHANNEL_TRANSPORT.WS, wholeMessages }
    : {
        ...common,
        type: CHANNEL_TRANSPORT.SSE,
        wholeMessages,
        queueOf: () => ({
          waitingPublishes: () => 0,
          dropUngiven: () => 0,
          dropWaitingPublishes() {},
          dropWaitingFrom() {},
          copiedBytes: 0,
          whenTaken() {},
          whenLetGo() {},
          path: new PathEstimate(),
          receipt() {},
          waitsForRoom() {},
        }),
      }
  const sender = new WireSender({
    wire: {},
    transport,
    pingInterval: 30_000,
    heldChannels: () => undefined,
    attaching: new Set(),
    onPastBacklog() {},
  })
  const { path } = sender
  path.handed(WIRE_SEND_AHEAD_MIN_BYTES)
  const ask = path.takeDueMark(0, 'data')
  const mark = ask && decode(ask)
  if (mark?.tag !== TAG.RECEIPT_REQ) throw new Error('no RECEIPT_REQ')
  const timing = { mark: mark.mark, arrivedMs: 4, writtenMs: 4, span: null }
  path.receipt({ frontier: WIRE_SEND_AHEAD_MIN_BYTES, timing, rows: [] }, 8)
  return sender
}

test("an SSE wire counts lossy values as its events' bytes, a WebSocket as their own", () => {
  // The path carries 2,457,600 bytes in the 300 ms of slack: 2,000,000 bytes go in 2,666,675 of SSE events, and
  // 1,800,000 in 2,400,008.
  expect(senderOn(false).lossyFallsBehind(2_000_000, 8, 8)).toBe(true)
  expect(senderOn(false).lossyFallsBehind(1_800_000, 8, 8)).toBe(false)
  expect(senderOn(true).lossyFallsBehind(2_000_000, 8, 8)).toBe(false)
})
