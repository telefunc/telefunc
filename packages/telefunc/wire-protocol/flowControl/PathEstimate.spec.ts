// One direction of a wire as its sender measures it from the receiver's RECEIPTs, on a controlled clock.

import { afterEach, beforeEach, describe, expect, test, vi } from 'vitest'
import { PathEstimate } from './PathEstimate.js'
import { decode, type Receipt } from '../wire/frame.js'
import { TAG } from '../wire/tags.js'
import { ProtocolViolationError } from '../wire/protocolViolation.js'
import { WIRE_SEND_AHEAD_MIN_BYTES } from '../constants.js'

beforeEach(() => vi.useFakeTimers({ now: 0, toFake: ['Date', 'performance', 'setTimeout', 'clearTimeout'] }))
afterEach(() => vi.useRealTimers())

/** A link of `rate` bytes per ms and `oneWay` ms each way, between a sender and a receiver that answers each mark at
 *  once. */
function link({ rate, oneWay }: { rate: number; oneWay: number }) {
  const path = new PathEstimate()
  /** When the link is free to carry the next byte, and what the receiver read, by when. */
  let free = 0
  let read = 0
  const marks: { id: number; end: number }[] = []
  return {
    path,
    /** Hands `bytes` now, a mark behind them. */
    send(bytes: number) {
      path.handed(bytes)
      const frame = decode(path.mark(performance.now()))
      if (frame.tag !== TAG.RECEIPT_REQ) throw new Error('no mark')
      marks.push({ id: frame.mark, end: path.sent })
    },
    /** Delivers every mark sent, in order, as the link carries its bytes, and the RECEIPT of each, `back` ms late. */
    deliver(back = 0) {
      const sentAt = performance.now()
      let prior: { mark: number; at: number } | null = null
      for (const { id, end } of marks.splice(0)) {
        free = Math.max(free, sentAt) + (end - read) / rate
        read = end
        const arrived = free + oneWay
        const receipt: Receipt = {
          frontier: end,
          timing: {
            mark: id,
            arrivedMs: Math.floor(arrived),
            writtenMs: Math.floor(arrived),
            span: prior === null ? null : { mark: prior.mark, us: Math.round((arrived - prior.at) * 1000) },
          },
          rows: [],
        }
        prior = { mark: id, at: arrived }
        vi.advanceTimersByTime(arrived + oneWay + back - performance.now())
        path.receipt(receipt, performance.now())
      }
    },
  }
}

describe('with no rate measured', () => {
  test('data has a send-ahead, growing with what was read', () => {
    const path = new PathEstimate()
    expect(path.room()).toBe(WIRE_SEND_AHEAD_MIN_BYTES)
    path.handed(WIRE_SEND_AHEAD_MIN_BYTES)
    expect(path.room()).toBe(0)
    path.receipt({ frontier: WIRE_SEND_AHEAD_MIN_BYTES, timing: null, rows: [] }, 0)
    expect(path.room()).toBe(2 * WIRE_SEND_AHEAD_MIN_BYTES)
  })
})

describe('the rate', () => {
  test('two marks of one busy interval measure the rate the link carried between them', () => {
    const { path, send, deliver } = link({ rate: 50, oneWay: 200 })
    send(64 * 1024)
    send(64 * 1024)
    deliver()
    expect(path.rate).toBeCloseTo(50, 0)
    expect(path.baseRtt).toBeGreaterThanOrEqual(400)
  })

  test('a quiet path keeps its rate, however long it stays quiet', () => {
    const { path, send, deliver } = link({ rate: 50, oneWay: 200 })
    send(64 * 1024)
    send(64 * 1024)
    deliver()
    vi.advanceTimersByTime(3_600_000)
    expect(path.rate).toBeCloseTo(50, 0)
  })

  test('a queue on the way back alone leaves the forward rate as it was', () => {
    const { path, send, deliver } = link({ rate: 50, oneWay: 200 })
    send(64 * 1024)
    send(64 * 1024)
    deliver()
    for (let round = 0; round < 3; round++) {
      send(64 * 1024)
      send(64 * 1024)
      deliver(2_000)
    }
    expect(path.rate).toBeCloseTo(50, 0)
  })
})

describe('what a RECEIPT may say', () => {
  test('one of more than was sent ends the wire', () => {
    const path = new PathEstimate()
    path.handed(100)
    expect(() => path.receipt({ frontier: 101, timing: null, rows: [] }, 0)).toThrow(ProtocolViolationError)
  })

  test('one older than the newest says nothing new, across the u32 wrap', () => {
    const path = new PathEstimate()
    path.sent = 0xffff_fff0
    path.took = 0xffff_fff0
    path.handed(0x20)
    expect(path.receipt({ frontier: 0x10, timing: null, rows: [] }, 0)).toBe(true)
    expect(path.took).toBe(0x1_0000_0010)
    expect(path.receipt({ frontier: 0xffff_fff8, timing: null, rows: [] }, 0)).toBe(false)
    expect(path.took).toBe(0x1_0000_0010)
  })

  test('one of a mark handed behind bytes taken back says only what was read', () => {
    const path = new PathEstimate()
    path.handed(100)
    path.mark(0)
    path.handed(500)
    const mark = decode(path.mark(0))
    if (mark.tag !== TAG.RECEIPT_REQ) throw new Error('no mark')
    path.takenBack(500, 600)
    expect(path.sent).toBe(100)
    const timing = { mark: mark.mark, arrivedMs: 10, writtenMs: 10, span: null }
    expect(path.receipt({ frontier: 100, timing, rows: [] }, 20)).toBe(true)
  })
})
