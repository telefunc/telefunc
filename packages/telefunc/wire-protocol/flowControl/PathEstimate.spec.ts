// One direction of a wire as its sender measures it from the receiver's RECEIPTs, on a controlled clock.

import { afterEach, beforeEach, describe, expect, test, vi } from 'vitest'
import { Ingress, PathEstimate } from './PathEstimate.js'
import { decode, type Receipt } from '../wire/frame.js'
import { TAG } from '../wire/tags.js'
import { ProtocolViolationError } from '../wire/protocolViolation.js'
import { WIRE_MARK_MIN_BYTES, WIRE_SEND_AHEAD_MIN_BYTES } from '../constants.js'

beforeEach(() => vi.useFakeTimers({ now: 0, toFake: ['Date', 'performance', 'setTimeout', 'clearTimeout'] }))
afterEach(() => vi.useRealTimers())

/** The RECEIPT_REQ `frame` decoded, which must be one. */
function reqOf(frame: Uint8Array<ArrayBuffer> | null) {
  const decoded = frame === null ? null : decode(frame)
  if (decoded?.tag !== TAG.RECEIPT_REQ) throw new Error('no RECEIPT_REQ')
  return decoded
}

/** A receipt of `frontier` read, timing `mark`, which arrived at `arrivedMs` and was answered at once. */
function receiptOf(
  frontier: number,
  mark: number,
  arrivedMs: number,
  span: { mark: number; us: number } | null = null,
) {
  const receipt: Receipt = { frontier, timing: { mark, arrivedMs, writtenMs: arrivedMs, span }, rows: [] }
  return receipt
}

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
    // A busy run that begins on an empty path starts it over: what was read before says nothing of it.
    path.rests(false)
    path.handed(1)
    expect(path.room()).toBe(WIRE_SEND_AHEAD_MIN_BYTES - 1)
  })

  test('a blocked wire asks once, with no rows, and its answer bounds the rate by the burst it read', () => {
    const path = new PathEstimate()
    path.handed(WIRE_SEND_AHEAD_MIN_BYTES)
    const ask = reqOf(path.takeDueMark(0, 'data'))
    expect(ask.demand).toEqual({ roundUs: 0, rows: [] })
    path.handed(1)
    expect(path.takeDueMark(0, 'data')).toBe(null)
    path.receipt(receiptOf(WIRE_SEND_AHEAD_MIN_BYTES, ask.mark, 4), 8)
    expect(path.rate).toBe(WIRE_SEND_AHEAD_MIN_BYTES / 8)
    // A lossy value that waits asks for nothing: its mark keeps the cadence.
    expect(reqOf(path.takeDueMark(8, 'lossy')).demand).toBe(null)
  })

  test('an ask whose receipt times the demand read with it still bounds the rate', () => {
    const path = new PathEstimate()
    path.handed(WIRE_SEND_AHEAD_MIN_BYTES)
    reqOf(path.takeDueMark(0, 'data'))
    const demand = reqOf(path.mark(0, { roundUs: 0, rows: [{ ix: 1, axes: 1 }] }))
    path.receipt(receiptOf(WIRE_SEND_AHEAD_MIN_BYTES, demand.mark, 4), 8)
    expect(path.rate).toBe(WIRE_SEND_AHEAD_MIN_BYTES / 8)
  })

  test('a lossy value that waits asks, however many marks behind the values before it wait for a batch POST', () => {
    const path = new PathEstimate(855)
    // Values of 5.5 KiB each 16 ms, a mark behind each deep in the send-ahead, till the send-ahead is out.
    let at = 0
    for (; path.takesLossy(5504, at); at += 16) {
      path.handed(5504)
      path.takeDueMark(at, null)
    }
    const ask = reqOf(path.takeDueMark(at, 'lossy'))
    expect(ask.demand).toEqual({ roundUs: 0, rows: [] })
    expect(path.takeDueMark(at + 16, 'lossy')).toBe(null)
  })

  test('a blocked caller with nothing in flight asks for nothing', () => {
    const path = new PathEstimate(855)
    path.handed(1000)
    const mark = reqOf(path.mark(0)).mark
    path.receipt(receiptOf(1000, mark, 4), 8)
    expect(path.measured).toBe(false)
    expect(path.takeDueMark(8, 'lossy')).toBe(null)
    expect(path.takeDueMark(16, 'data')).toBe(null)
  })

  test('a lossy value that waits asks even when feedbackFloor is 0 (equal throttle and idle delay)', () => {
    const path = new PathEstimate(0)
    let at = 0
    for (; path.takesLossy(5504, at); at += 16) {
      path.handed(5504)
      path.takeDueMark(at, null)
    }
    const ask = reqOf(path.takeDueMark(at, 'lossy'))
    expect(ask.demand).toEqual({ roundUs: 0, rows: [] })
    expect(path.takeDueMark(at + 16, 'lossy')).toBe(null)
  })

  test('a blocked caller on free receipts waits on its unanswered mark so slow-start stays open', () => {
    const path = new PathEstimate(0)
    path.handed(WIRE_MARK_MIN_BYTES)
    const passive = reqOf(path.takeDueMark(0, null))
    expect(passive.demand).toBe(null)
    path.handed(WIRE_SEND_AHEAD_MIN_BYTES - WIRE_MARK_MIN_BYTES)
    expect(path.takeDueMark(0, 'data')).toBe(null)
    path.receipt(receiptOf(WIRE_MARK_MIN_BYTES, passive.mark, 10), 20)
    expect(path.measured).toBe(false)
  })

  test("a pair across a path that stood empty isn't a rate", () => {
    const path = new PathEstimate()
    path.handed(WIRE_MARK_MIN_BYTES)
    const first = reqOf(path.mark(0)).mark
    path.receipt(receiptOf(WIRE_MARK_MIN_BYTES, first, 5), 10)
    path.rests(false)
    path.handed(WIRE_MARK_MIN_BYTES)
    const second = reqOf(path.mark(100)).mark
    const span = { mark: first, us: 200_000 }
    path.receipt(receiptOf(2 * WIRE_MARK_MIN_BYTES, second, 205, span), 210)
    expect(path.measured).toBe(false)
  })
})

describe('marks where a receipt is free', () => {
  test('a burst written at once is marked every quarter of its send-ahead', () => {
    // One ask read 64 KiB in 8 ms: 8 KiB/ms, so two 20 ms turns are a 320 KiB send-ahead.
    const path = new PathEstimate()
    path.handed(WIRE_SEND_AHEAD_MIN_BYTES)
    path.receipt(receiptOf(WIRE_SEND_AHEAD_MIN_BYTES, reqOf(path.takeDueMark(0, 'data')).mark, 4), 8)
    const markedAt: number[] = []
    for (let i = 0; i < 80; i++) {
      path.handed(4 * 1024)
      if (path.takeDueMark(9, null) !== null) markedAt.push((path.sent - WIRE_SEND_AHEAD_MIN_BYTES) / 1024)
    }
    expect(markedAt).toEqual([16, 96, 176, 256])
  })
})

describe('marks where a receipt costs a request', () => {
  test('wait for half the send-ahead in flight', () => {
    const path = new PathEstimate(225)
    path.handed(WIRE_SEND_AHEAD_MIN_BYTES)
    path.receipt(receiptOf(WIRE_SEND_AHEAD_MIN_BYTES, reqOf(path.takeDueMark(0, 'data')).mark, 4), 8)
    path.rests(false)
    path.handed(WIRE_MARK_MIN_BYTES)
    expect(path.takeDueMark(1_000, null)).toBe(null)
    path.handed(path.room())
    expect(path.takeDueMark(1_000, null)).not.toBe(null)
  })
})

describe("a mark's receipt", () => {
  test('goes as this task ends, urgent where its sender waits on it', async () => {
    const sendReceipt = vi.fn()
    const ingress = new Ingress({ sendReceipt })
    ingress.marked(1, true)
    expect(sendReceipt).not.toHaveBeenCalled()
    await Promise.resolve()
    expect(sendReceipt).toHaveBeenLastCalledWith(expect.any(Uint8Array), 'urgent-flow-control')
    ingress.marked(2, false)
    await Promise.resolve()
    expect(sendReceipt).toHaveBeenLastCalledWith(expect.any(Uint8Array), 'flow-control')
    expect(sendReceipt).toHaveBeenCalledTimes(2)
  })

  test('carries the grants its demand calls for, all in one receipt', async () => {
    const sendReceipt = vi.fn()
    const ingress = new Ingress({ sendReceipt })
    ingress.marked(7, true)
    for (const ix of [1, 2, 3])
      ingress.grant(ix, () => ({ ix, lastSeq: 0, byteLimit: 10, msgLimit: 1 }), 'urgent-flow-control')
    await Promise.resolve()
    expect(sendReceipt).toHaveBeenCalledTimes(1)
    const [frame, urgency] = sendReceipt.mock.calls[0] ?? []
    const receipt = decode(frame)
    if (receipt.tag !== TAG.RECEIPT) throw new Error('no RECEIPT')
    expect(urgency).toBe('urgent-flow-control')
    expect(receipt.timing?.mark).toBe(7)
    expect(receipt.rows.map(({ ix }) => ix)).toEqual([1, 2, 3])
  })

  test('a grant that rides goes as urgent as the receipt it rides with', async () => {
    const sendReceipt = vi.fn()
    const ingress = new Ingress({ sendReceipt })
    ingress.grant(1, () => ({ ix: 1, lastSeq: 0, byteLimit: 10, msgLimit: 1 }), 'acknowledgement')
    ingress.marked(7, false)
    ingress.grant(2, () => ({ ix: 2, lastSeq: 0, byteLimit: 10, msgLimit: 1 }), 'acknowledgement')
    await Promise.resolve()
    expect(sendReceipt).toHaveBeenCalledTimes(1)
    expect(sendReceipt).toHaveBeenLastCalledWith(expect.any(Uint8Array), 'flow-control')
  })
})

describe('the rate', () => {
  test('two marks of one busy run measure the rate the link carried between them', () => {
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

  /** On a 50 bytes/ms link 25 ms each way, its rate measured: the rate after five 16 KiB frames sent `every` ms apart
   *  that the receiver reads at `readAt(i)`, ms after the first went. */
  function rateAfter(every: number, readAt: (i: number) => number) {
    const { path, send, deliver } = link({ rate: 50, oneWay: 25 })
    send(64 * 1024)
    send(64 * 1024)
    deliver()
    const start = performance.now() + 100
    let prior: { mark: number; arrived: number } | null = null
    const marks = Array.from({ length: 5 }, (_, i) => {
      path.handed(16 * 1024)
      return { mark: reqOf(path.mark(start + i * every)).mark, end: path.sent }
    })
    for (const [i, { mark, end }] of marks.entries()) {
      const arrived = start + readAt(i)
      const span = prior && { mark: prior.mark, us: Math.round((arrived - prior.arrived) * 1000) }
      const timing = { mark, arrivedMs: Math.floor(arrived), writtenMs: Math.floor(arrived), span }
      path.receipt({ frontier: end, timing, rows: [] }, arrived + 25)
      prior = { mark, arrived }
    }
    return path.rate
  }

  test('frames offered a fifth faster than the link carries them stand in a queue, which takes a quarter off', () => {
    // 327.68 ms on the link each, sent 270 ms apart: each arrives 58 ms further behind its send.
    expect(rateAfter(270, (i) => 25 + 327.68 * (i + 1))).toBeCloseTo(37.5, 1)
  })

  test("a receiver that falls behind once and then keeps pace with the sends isn't a queue", () => {
    // The first frame read as it arrives and the rest 120 ms late, a busy reader's: the forward leg past its slack.
    expect(rateAfter(400, (i) => 25 + 327.68 + (i === 0 ? 0 : 120) + 400 * i)).toBeCloseTo(50, 1)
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

describe("a demand's round", () => {
  /** A path measured by one ask: its receipt arrived 4 ms after it went and came back 4 ms later, so 8 ms is its base
   *  round trip. Then a mark at 10 ms, which the receiver read at `readMs` and whose receipt came back at `backMs`. */
  function pathAfter(readMs: number, backMs: number) {
    const path = new PathEstimate()
    path.handed(WIRE_SEND_AHEAD_MIN_BYTES)
    path.receipt(receiptOf(WIRE_SEND_AHEAD_MIN_BYTES, reqOf(path.takeDueMark(0, 'data')).mark, 4), 8)
    vi.advanceTimersByTime(10)
    path.handed(100)
    const mark = reqOf(path.mark(10)).mark
    path.receipt(receiptOf(WIRE_SEND_AHEAD_MIN_BYTES + 100, mark, readMs), backMs)
    return path
  }

  test('counts how late receipts come back, which a grant waits too', () => {
    expect(pathAfter(14, 38).roundUs).toBe(28_000)
  })

  test('leaves out how late the receiver read, which a larger window only lengthens', () => {
    expect(pathAfter(34, 38).roundUs).toBe(8_000)
  })
})

describe('lossy values', () => {
  /** A path of 8 KiB/ms and an 8 ms base round trip, then a mark at 10 ms that its reader read 20 ms late, at 34 ms, and
   *  whose receipt came back at 38 ms as fast as the first: a forward delay of the reader's own, nothing on the way back. */
  function pathReadLate() {
    const path = new PathEstimate()
    path.handed(WIRE_SEND_AHEAD_MIN_BYTES)
    path.receipt(receiptOf(WIRE_SEND_AHEAD_MIN_BYTES, reqOf(path.takeDueMark(0, 'data')).mark, 4), 8)
    path.handed(100)
    path.receipt(receiptOf(WIRE_SEND_AHEAD_MIN_BYTES + 100, reqOf(path.mark(10)).mark, 34), 38)
    return path
  }

  test("fall behind past a round trip and the slack, which a reader's own delay doesn't lengthen", () => {
    const path = pathReadLate()
    expect(path.fallsBehind(1, 0, 307)).toBe(false)
    expect(path.fallsBehind(1, 0, 309)).toBe(true)
  })

  test("have a round trip's worth in flight, which a reader's own delay doesn't widen", () => {
    const path = pathReadLate()
    // 8 KiB/ms past a gain of a quarter over an 8 ms round trip: 80 KiB.
    path.handed(80 * 1024 + 1)
    expect(path.takesLossy(1, 40)).toBe(false)
  })

  test('go once their pace is within a ms of its end, as a timer waiting it out may wake that early', () => {
    const path = pathReadLate()
    // A round trip's worth in flight, so the pace holds the next value: 20 KiB at 10 KiB/ms lets it go at 42 ms.
    path.handed(64 * 1024)
    expect(path.takesLossy(20 * 1024, 40)).toBe(true)
    expect(path.takesLossy(20 * 1024, 40.9)).toBe(false)
    expect(path.lossyWaitMs(40.9)).toBeGreaterThan(1)
    expect(path.takesLossy(20 * 1024, 41.5)).toBe(true)
  })

  test('go at the full gain on a path that stood empty past half the window', () => {
    const path = pathReadLate()
    vi.advanceTimersByTime(6_000)
    expect(path.takesLossy(8192, 6_000)).toBe(true)
    // 8 KiB at 8 KiB/ms past a gain of a quarter.
    expect(path.lossyWaitMs(6_000)).toBeCloseTo(0.8, 6)
  })
})

describe('a long-lived path', () => {
  /** A path of an 8 ms round trip, after two marks 5 s apart at each of `starts`, to a peer whose clock reads `peerMs`. */
  function pathAfterPairs(starts: number[], peerMs: (at: number) => number) {
    const path = new PathEstimate()
    for (const start of starts) {
      for (const at of [start, start + 5_000]) {
        vi.setSystemTime(at)
        path.handed(WIRE_SEND_AHEAD_MIN_BYTES)
        const mark = reqOf(at === 0 ? path.takeDueMark(at, 'data') : path.mark(at)).mark
        path.receipt(receiptOf(path.sent, mark, peerMs(at + 4) >>> 0), at + 8)
      }
    }
    return path
  }

  test("reads its peer's clock on past half its span", () => {
    // Every hundredth of the 24.9 days of half the u32 span, to a peer whose clock wraps within the fiftieth pair: the
    // hundredth straddles half the span since the first.
    const step = Math.floor(2 ** 31 / 100)
    const path = pathAfterPairs(
      Array.from({ length: 102 }, (_, i) => i * step),
      (at) => at - (50 * step + 2_500),
    )
    expect(path.baseRtt).toBe(8)
    expect(path.roundUs).toBe(8_000)
  })

  test("follows its peer's clock as it drifts", () => {
    // Every hour for two days, to a peer whose clock fell 50 ppm behind by each pair: 8.6 s by the last.
    const hours = Array.from({ length: 48 }, (_, i) => i * 3_600_000)
    const path = pathAfterPairs(hours, (at) => at - Math.round(Math.floor(at / 3_600_000) * 3_600_000 * 50e-6))
    expect(path.baseRtt).toBe(8)
    expect(path.roundUs).toBe(8_000)
  })

  test('takes a longer way back as its base round trip within the window', () => {
    // A mark each 50 ms, 10 ms each way, till the way back takes 110 ms from 1 s on.
    const path = new PathEstimate()
    const receipts: { at: number; receipt: Receipt }[] = []
    let prior: number | null = null
    for (let at = 0; at <= 11_050; at += 50) {
      for (let next = receipts[0]; next !== undefined && next.at <= at; next = receipts[0]) {
        receipts.shift()
        path.receipt(next.receipt, next.at)
      }
      path.handed(16 * 1024)
      const mark = reqOf(at === 0 ? path.takeDueMark(at, 'data') : path.mark(at)).mark
      const span = prior === null ? null : { mark: prior, us: 50_000 }
      receipts.push({ at: at + (at < 1_000 ? 20 : 120), receipt: receiptOf(path.sent, mark, at + 10, span) })
      prior = mark
    }
    // The last receipt of a 10 ms way back came at 970 ms: the window holds none of it past 10 970 ms.
    expect(path.baseRtt).toBe(120)
    // A value waiting 380 ms is within its 120 ms round trip and the 300 ms slack.
    expect(path.fallsBehind(100, 11_620, 12_000)).toBe(false)
  })

  test('measures anew a busy run after it stood quiet past the window', () => {
    const path = new PathEstimate()
    path.handed(WIRE_SEND_AHEAD_MIN_BYTES)
    path.receipt(receiptOf(WIRE_SEND_AHEAD_MIN_BYTES, reqOf(path.takeDueMark(0, 'data')).mark, 4), 8)
    path.rests(false)
    vi.advanceTimersByTime(9_000)
    expect(path.measured).toBe(true)
    vi.advanceTimersByTime(2_000)
    expect(path.measured).toBe(false)
    path.handed(1)
    expect(path.measured).toBe(false)
    expect(path.room()).toBe(WIRE_SEND_AHEAD_MIN_BYTES - 1)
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
