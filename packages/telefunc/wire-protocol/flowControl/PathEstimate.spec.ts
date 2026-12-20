// One direction of a wire as its sender measures it from the receiver's RECEIPTs, on a controlled clock.

import { afterEach, beforeEach, describe, expect, test, vi } from 'vitest'
import { Ingress } from './Ingress.js'
import { PathEstimate } from './PathEstimate.js'
import { TaskEnd } from './TaskEnd.js'
import { decode, encode, type Receipt } from '../wire/frame.js'
import { SocketSender } from '../wire/SocketSender.js'
import { StreamSender } from '../wire/StreamSender.js'
import { TAG } from '../wire/tags.js'
import { ProtocolViolationError } from '../wire/protocolViolation.js'
import { LOSSY_CONFIRM_SLACK_MS, WIRE_MARK_MIN_BYTES, WIRE_SEND_AHEAD_MIN_BYTES } from '../constants.js'

beforeEach(() => vi.useFakeTimers({ now: 0, toFake: ['Date', 'performance', 'setTimeout', 'clearTimeout'] }))
afterEach(() => vi.useRealTimers())

/** An ingress on a wire of its own, whose receipts owed past riding go to `sendReceipt` as the task ends. */
function ingressOf(sendReceipt: () => void): Ingress {
  const taskEnd = new TaskEnd({ demands() {}, receipt: () => ingress.endTask(), carrier() {} })
  const ingress = new Ingress({ sendReceipt, touchTaskEnd: taskEnd.touch })
  return ingress
}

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
  const receipt: Receipt = { frontier, timing: { mark, arrivedMs, writtenMs: arrivedMs, span }, released: [], rows: [] }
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
          released: [],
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
    path.receipt({ frontier: WIRE_SEND_AHEAD_MIN_BYTES, timing: null, released: [], rows: [] }, 0)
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

  test('a few bytes the sender had measure no rate: a burst after them finds the send-ahead grown by what was read', () => {
    const path = new PathEstimate()
    path.handed(200)
    path.receipt(receiptOf(200, reqOf(path.mark(0)).mark, 1), 2)
    expect(path.measured).toBe(false)
    expect(path.room()).toBe(WIRE_SEND_AHEAD_MIN_BYTES + 200)
  })

  test('a busy run that begins on an empty path is timed from its own start, not across the idle before it', () => {
    const path = new PathEstimate()
    path.handed(WIRE_MARK_MIN_BYTES)
    path.receipt(receiptOf(WIRE_MARK_MIN_BYTES, reqOf(path.mark(0)).mark, 5), 10)
    expect(path.rate).toBeCloseTo(WIRE_MARK_MIN_BYTES / 10)
    vi.advanceTimersByTime(100_000)
    path.rests(false)
    path.handed(WIRE_MARK_MIN_BYTES)
    path.receipt(receiptOf(2 * WIRE_MARK_MIN_BYTES, reqOf(path.mark(100_000)).mark, 100_002), 100_005)
    expect(path.rate).toBeCloseTo(WIRE_MARK_MIN_BYTES / 5)
  })

  test('a busy run after unmarked bytes that drew no receipt counts neither them nor the idle since', () => {
    const path = new PathEstimate()
    path.handed(100)
    path.rests(false)
    vi.advanceTimersByTime(100_000)
    path.handed(WIRE_MARK_MIN_BYTES)
    path.receipt(receiptOf(100 + WIRE_MARK_MIN_BYTES, reqOf(path.mark(100_000)).mark, 100_002), 100_005)
    expect(path.rate).toBeCloseTo(WIRE_MARK_MIN_BYTES / 5)
  })

  test("a pass that ends with a mark's worth in flight unmarked keeps its busy run: its rate counts those bytes", () => {
    const path = new PathEstimate()
    path.handed(4 * WIRE_MARK_MIN_BYTES)
    path.rests(false)
    vi.advanceTimersByTime(10)
    path.handed(4 * WIRE_MARK_MIN_BYTES)
    path.receipt(receiptOf(8 * WIRE_MARK_MIN_BYTES, reqOf(path.mark(10)).mark, 45), 50)
    expect(path.rate).toBeCloseTo((8 * WIRE_MARK_MIN_BYTES) / 50)
  })
})

describe('marks', () => {
  test('ride lossy values, a round apart, till half the send-ahead is in flight', () => {
    const path = new PathEstimate(225)
    path.handed(WIRE_SEND_AHEAD_MIN_BYTES)
    path.receipt(receiptOf(WIRE_SEND_AHEAD_MIN_BYTES, reqOf(path.takeDueMark(0, 'data')).mark, 4), 8)
    path.rests(false)
    path.handed(WIRE_MARK_MIN_BYTES)
    expect(path.takeDueMark(1_000, null)).toBe(null)
    expect(path.takesLossy(100, 1_000)).toBe(true)
    path.handed(100)
    expect(reqOf(path.takeDueMark(1_000, null)).sentMs).toBe(1_000)
    expect(path.takesLossy(100, 1_100)).toBe(true)
    path.handed(100)
    expect(path.takeDueMark(1_100, null)).toBe(null)
    path.handed(path.room())
    expect(reqOf(path.takeDueMark(1_300, null))).toMatchObject({ demand: null, sentMs: null })
  })

  test('a blocked sender asks past a riding mark, whose answer waits for a message to ride', () => {
    const path = new PathEstimate()
    expect(path.takesLossy(100, 0)).toBe(true)
    path.handed(100)
    expect(reqOf(path.takeDueMark(0, null)).sentMs).toBe(0)
    path.handed(WIRE_SEND_AHEAD_MIN_BYTES)
    expect(reqOf(path.takeDueMark(1, 'data')).demand).toEqual({ roundUs: 0, rows: [] })
  })

  test('a waiting lossy stream on a batched uplink sends one prompt mark until answered, while blocked data still asks', () => {
    const path = new PathEstimate(50)
    path.handed(WIRE_SEND_AHEAD_MIN_BYTES)
    const lossyMark = reqOf(path.takeDueMark(0, 'lossy'))
    expect(lossyMark.demand).toBe(null)
    expect(lossyMark.sentMs).toBe(null)
    expect(path.takeDueMark(1, 'lossy')).toBe(null)
    expect(reqOf(path.takeDueMark(2, 'data')).demand).toEqual({ roundUs: 0, rows: [] })
    expect(path.takeDueMark(3, 'data')).toBe(null)
    path.receipt(receiptOf(WIRE_SEND_AHEAD_MIN_BYTES, lossyMark.mark, 10), 20)
    path.handed(100)
    expect(reqOf(path.takeDueMark(20, 'lossy')).demand).toBe(null)
  })
})

describe("a mark's receipt", () => {
  test('goes as this task ends, urgent where its sender waits on it', async () => {
    const sendReceipt = vi.fn()
    const ingress = ingressOf(sendReceipt)
    ingress.marked({ mark: 1, demand: { roundUs: 0, rows: [] }, sentMs: null })
    expect(sendReceipt).not.toHaveBeenCalled()
    await Promise.resolve()
    expect(sendReceipt).toHaveBeenLastCalledWith(expect.any(Uint8Array), 'urgent-flow-control')
    ingress.marked({ mark: 2, demand: null, sentMs: null })
    await Promise.resolve()
    expect(sendReceipt).toHaveBeenLastCalledWith(expect.any(Uint8Array), 'flow-control')
    expect(sendReceipt).toHaveBeenCalledTimes(2)
  })

  test('carries the grants its demand calls for, all in one receipt', async () => {
    const sendReceipt = vi.fn()
    const ingress = ingressOf(sendReceipt)
    ingress.marked({ mark: 7, demand: { roundUs: 0, rows: [] }, sentMs: null })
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

  test('names a channel this side let go once, riding, its grant gone with it', async () => {
    const sendReceipt = vi.fn()
    const ingress = ingressOf(sendReceipt)
    ingress.grant(4, () => ({ ix: 4, lastSeq: 0, byteLimit: 10, msgLimit: 1 }), 'acknowledgement')
    ingress.release(4)
    await Promise.resolve()
    expect(sendReceipt).not.toHaveBeenCalled()
    expect(decode(ingress.takeRider() ?? new Uint8Array())).toMatchObject({ released: [4], rows: [] })
    ingress.grant(5, () => ({ ix: 5, lastSeq: 0, byteLimit: 10, msgLimit: 1 }), 'acknowledgement')
    expect(decode(ingress.takeRider() ?? new Uint8Array())).toMatchObject({ released: [], rows: [{ ix: 5 }] })
  })

  test('a grant that rides goes as urgent as the receipt it rides with', async () => {
    const sendReceipt = vi.fn()
    const ingress = ingressOf(sendReceipt)
    ingress.grant(1, () => ({ ix: 1, lastSeq: 0, byteLimit: 10, msgLimit: 1 }), 'acknowledgement')
    ingress.marked({ mark: 7, demand: null, sentMs: null })
    ingress.grant(2, () => ({ ix: 2, lastSeq: 0, byteLimit: 10, msgLimit: 1 }), 'acknowledgement')
    await Promise.resolve()
    expect(sendReceipt).toHaveBeenCalledTimes(1)
    expect(sendReceipt).toHaveBeenLastCalledWith(expect.any(Uint8Array), 'flow-control')
  })
})

describe('riding marks', () => {
  /** An ingress that reads riding marks sent 150 ms apart, the `n`th arriving `late[n]` ms late, and the urgency of
   *  each receipt it sends at once. */
  async function alarms(late: number[]) {
    const sendReceipt = vi.fn()
    const ingress = ingressOf(sendReceipt)
    const sent: (string | null)[] = []
    for (const [n, ms] of late.entries()) {
      ingress.arrived(150 * n + ms)
      ingress.marked({ mark: n + 1, demand: null, sentMs: 150 * n })
      const before = sendReceipt.mock.calls.length
      await Promise.resolve()
      sent.push(sendReceipt.mock.calls.length > before ? (sendReceipt.mock.lastCall?.[1] ?? null) : null)
    }
    return { sent, rider: ingress.takeRider() }
  }

  test('owe a receipt that only rides, through jitter within the slack', async () => {
    const { sent, rider } = await alarms([10, 35, 5, 40, 12, 30, 0])
    expect(sent).toEqual([null, null, null, null, null, null, null])
    expect(decode(rider ?? new Uint8Array())).toMatchObject({ tag: TAG.RECEIPT, timing: { mark: 7 } })
  })

  test('raise an alarm where arrivals spread past the slack twice in a row, each time', async () => {
    const { sent } = await alarms([0, 40, 80, 120, 120])
    expect(sent).toEqual([null, null, 'flow-control', 'flow-control', null])
  })

  test('raise an alarm where arrivals spread past three times the slack once, as a stall that clears does', async () => {
    const { sent } = await alarms([0, 0, 200, 0, 0])
    expect(sent).toEqual([null, null, 'flow-control', null, null])
  })

  test('take marks sent apart past an idle as a new start', async () => {
    const sendReceipt = vi.fn()
    const ingress = ingressOf(sendReceipt)
    ingress.arrived(0)
    ingress.marked({ mark: 1, demand: null, sentMs: 0 })
    ingress.arrived(60_000)
    ingress.marked({ mark: 2, demand: null, sentMs: 20_000 })
    await Promise.resolve()
    expect(sendReceipt).not.toHaveBeenCalled()
  })
})

describe('the rate', () => {
  test("a busy run's first round measures the link by the train between two marks, with no round trip in it", () => {
    const { path, send, deliver } = link({ rate: 50, oneWay: 200 })
    send(64 * 1024)
    send(64 * 1024)
    deliver()
    const rate = path.rate
    expect(rate).toBeCloseTo(50, 1)
    expect(path.baseRtt).toBeGreaterThanOrEqual(400)
    vi.advanceTimersByTime(3_600_000)
    expect(path.rate).toBe(rate)
  })

  // A hundred 4 KiB values handed at once on a fresh path 55 ms each way, whose link carries a mark's worth within a
  // clock's span: the rest of them go after one round trip.
  test("a fresh path's first round leaves room for a burst on a fast link a long round trip away", () => {
    const path = new PathEstimate()
    const marks: { id: number; end: number }[] = []
    while (path.room() > 0) {
      path.handed(4096)
      const mark = path.takeDueMark(0, null)
      if (mark !== null) marks.push({ id: reqOf(mark).mark, end: path.sent })
    }
    path.rests(true)
    expect(path.takeDueMark(0, 'data')).toBe(null)
    expect(marks.map(({ end }) => end)).toEqual([8 * 4096, 12 * 4096])
    const [first, second] = marks as [{ id: number; end: number }, { id: number; end: number }]
    vi.advanceTimersByTime(110)
    path.receipt(receiptOf(first.end, first.id, 55), 110)
    path.receipt(receiptOf(second.end, second.id, 55, { mark: first.id, us: 500 }), 110)
    expect(path.rate).toBe(16 * 1024)
    expect(path.room()).toBeGreaterThan(100 * 4096)
  })

  test('a queue on the way back alone leaves the forward rate as it was', () => {
    const { path, send, deliver } = link({ rate: 50, oneWay: 200 })
    send(64 * 1024)
    send(64 * 1024)
    deliver()
    for (let round = 0; round < 6; round++) {
      send(64 * 1024)
      send(64 * 1024)
      deliver(2_000)
    }
    expect(path.rate).toBeCloseTo(50, 1)
  })
})

describe('the lossy pace', () => {
  test('values that go ahead of it on a path not yet full owe it nothing: it runs on from the last of them', () => {
    const { path, send, deliver } = link({ rate: 50, oneWay: 200 })
    send(64 * 1024)
    send(64 * 1024)
    deliver()
    // A value finds no room, so the path is contested and lossy values go at its pace.
    send(Math.ceil(path.room()))
    expect(path.takesLossy(1000, performance.now())).toBe(false)
    deliver()
    // Past the gain cycle's drain round, the pace yields while less than a round trip's worth is in flight.
    vi.advanceTimersByTime(2_000)
    const now = performance.now()
    for (let value = 0; value < 3; value++) {
      expect(path.takesLossy(1000, now)).toBe(true)
      path.handed(1000)
    }
    expect(path.lossyWaitMs(now)).toBeCloseTo(1000 / path.rate, 0)
  })

  // Waiting all but 10 ms of a round trip and the slack, a value arrives past them where the path takes 20 ms to carry it.
  test('values fall behind where their wait and their time on the path pass a round trip and the slack', () => {
    const { path, send, deliver } = link({ rate: 50, oneWay: 200 })
    // The arrivals spread out past their sends: the path bound the round that measures it.
    send(64 * 1024)
    send(64 * 1024)
    deliver()
    const now = performance.now()
    const since = now - (path.baseRtt + LOSSY_CONFIRM_SLACK_MS - 10)
    expect(path.fallsBehind(20 * path.rate, since, now)).toBe(true)
    expect(path.fallsBehind(1, since, now)).toBe(false)
  })

  // A first burst handed at once times its round trip with it: the rate it gives is only what the sender had. Data or a
  // lossy value that waits on it before a rate is measured waits on the send-ahead's own window.
  test.each(['nothing', 'data', 'a lossy value'])(
    'values fall behind by their wait alone while only the sender bound the rounds that measured the path, %s held',
    (held) => {
      const { path, send, deliver } = link({ rate: 50, oneWay: 200 })
      path.handed(WIRE_SEND_AHEAD_MIN_BYTES)
      if (held === 'data') path.rests(true)
      if (held === 'a lossy value') expect(path.takesLossy(1000, 0)).toBe(false)
      send(1)
      deliver()
      const now = performance.now()
      expect(path.fallsBehind(2 * (path.baseRtt + LOSSY_CONFIRM_SLACK_MS) * path.rate, now, now)).toBe(false)
      expect(path.fallsBehind(1, now - (path.baseRtt + LOSSY_CONFIRM_SLACK_MS + 1), now)).toBe(true)
    },
  )

  // A path that held data at 512 B/ms stands idle: its rate stays the prior its lossy pace starts from, though the path
  // may be faster now.
  test('values fall behind by their wait alone after the path stood idle, its rate kept', () => {
    const { path, send, deliver } = link({ rate: 512, oneWay: 2 })
    send(32_768)
    send(32_768)
    deliver()
    path.rests(false)
    const before = performance.now()
    expect(path.fallsBehind(524_288, before, before)).toBe(true)
    const rate = path.rate
    vi.advanceTimersByTime(18_500)
    path.handed(65_536)
    const now = performance.now()
    expect(path.rate).toBe(rate)
    expect(path.fallsBehind(524_288, now, now)).toBe(false)
    expect(path.fallsBehind(524_288, now - (path.baseRtt + LOSSY_CONFIRM_SLACK_MS + 1), now)).toBe(true)
  })

  // The same path's last 256 KiB went with no mark behind them, so no receipt read them before it stood idle.
  test.each(['data', 'a lossy value'])(
    'values fall behind by their wait alone after the path stood idle with bytes unmarked, %s coming first',
    (first) => {
      const { path, send, deliver } = link({ rate: 512, oneWay: 2 })
      send(32_768)
      send(32_768)
      deliver()
      path.handed(262_144)
      path.rests(false)
      // A short gap keeps the busy run, and its rounds.
      vi.advanceTimersByTime(10)
      path.handed(1)
      path.rests(false)
      expect(path.fallsBehind(524_288, performance.now(), performance.now())).toBe(true)
      const rate = path.rate
      vi.advanceTimersByTime(18_500)
      const now = performance.now()
      if (first === 'data') path.handed(65_536)
      else expect(path.takesLossy(65_536, now)).toBe(false)
      expect(path.fallsBehind(524_288, now, now)).toBe(false)
      // The mark behind them times only what went after the idle.
      const mark = reqOf(path.takeDueMark(now, first === 'data' ? null : 'lossy')).mark
      vi.advanceTimersByTime(4)
      path.receipt(receiptOf(path.sent, mark, Math.floor(now + 2)), now + 4)
      expect(path.rate).toBeGreaterThanOrEqual(rate)
      expect(path.fallsBehind(524_288, now + 4, now + 4)).toBe(false)
    },
  )
})

/** A `carrier`'s sender, whose path measured 512 B/ms in a round the path bound: unless `free`, its socket holds no
 *  copies and its stream asks for nothing. */
function senderOn(carrier: 'socket' | 'stream', { free }: { free: boolean }) {
  const sender =
    carrier === 'socket'
      ? new SocketSender({
          socket: { send() {}, copiesOnSend: true },
          owner: { copyRoom: () => (free ? Number.POSITIVE_INFINITY : 0), rider: () => null, onRoom() {} },
          pingInterval: 1_000,
          touchTaskEnd() {},
        })
      : new StreamSender({
          path: new PathEstimate(),
          write: () => free,
          flush: () => free,
          unitBytes: (bytes) => bytes,
          frameBytes: (size) => size,
          pingInterval: () => 1_000,
          rider: () => null,
          asking: true,
          onTaken() {},
          touchTaskEnd() {},
        })
  // Two marks behind 32 KiB each, answered 64 ms later, the second's bytes held for room.
  const { path } = sender
  for (const held of [false, true]) {
    path.handed(32_768)
    path.rests(held)
    const mark = reqOf(path.mark(performance.now())).mark
    path.rests(false)
    vi.advanceTimersByTime(64)
    path.receipt(receiptOf(path.sent, mark, performance.now() - 2), performance.now())
  }
  return sender
}

/** A RECONCILE of one channel goes whole; one of 1,024 channels takes more than a piece. */
function reconcile(going: 'whole' | 'in pieces') {
  const channels = going === 'whole' ? 1 : 1024
  const open = Array.from({ length: channels }, (_, ix) => ({ id: `channel-${ix}`, ix, lastSeq: 0 }))
  return encode.reconcile({ sessionId: 'session', attempt: 2, open })
}

// Opening another channel on the wire sends a RECONCILE, then the path stands idle.
describe('a control frame', () => {
  const cases = [
    ['socket', 'whole'],
    ['socket', 'in pieces'],
    ['stream', 'whole'],
  ] as const

  test.each(cases)(
    'ends its pass on a %s, going %s, so that the path resumes after it stood idle',
    (carrier, going) => {
      const sender = senderOn(carrier, { free: true })
      const { path } = sender
      expect(path.fallsBehind(524_288, performance.now(), performance.now())).toBe(true)
      const control = reconcile(going)
      expect(control.byteLength > path.sizes(1_000).piece).toBe(going === 'in pieces')
      sender.send(control)
      sender.endTask()
      vi.advanceTimersByTime(17_500)
      const now = performance.now()
      expect(path.takesLossy(65_536, now)).toBe(true)
      expect(path.fallsBehind(524_288, now, now)).toBe(false)
    },
  )

  test.each(cases)(
    'leaves the busy run of data that waits on a %s through the idle, beside one going %s',
    (carrier, going) => {
      const sender = senderOn(carrier, { free: false })
      const { path } = sender
      const control = reconcile(going)
      // The data waits as the control frame goes: a stream's first write takes its last pull, a socket lacks copy room.
      if (carrier === 'stream') sender.send(control)
      sender.send(encode.binary(0, new Uint8Array(1_000), 1))
      if (carrier === 'socket') sender.send(control)
      sender.endTask()
      const now = performance.now() + 17_500
      path.takesLossy(65_536, now)
      expect(path.fallsBehind(524_288, now, now)).toBe(true)
    },
  )
})

describe('the gain cycle', () => {
  test("starts as the path starts measuring, on a clock that counts from the epoch as workerd's does", () => {
    vi.advanceTimersByTime(1_796_935_371_156)
    const now = performance.now()
    const path = new PathEstimate()
    path.handed(WIRE_SEND_AHEAD_MIN_BYTES)
    const mark = reqOf(path.takeDueMark(now, null)).mark
    path.receipt(receiptOf(WIRE_SEND_AHEAD_MIN_BYTES, mark, Math.floor(now + 5) >>> 0), now + 10)
    expect(path.measured).toBe(true)
    // Its first round is the probe's, at 1.25 times the rate.
    expect(path.takesLossy(64 * 1024, now + 10)).toBe(true)
    expect(path.lossyWaitMs(now + 10)).toBeCloseTo((64 * 1024) / (1.25 * path.rate), 0)
  })
})

describe('what a RECEIPT may say', () => {
  test('one of more than was sent ends the wire', () => {
    const path = new PathEstimate()
    path.handed(100)
    expect(() => path.receipt({ frontier: 101, timing: null, released: [], rows: [] }, 0)).toThrow(
      ProtocolViolationError,
    )
  })

  test('one older than the newest says nothing new, across the u32 wrap', () => {
    const path = new PathEstimate()
    path.sent = 0xffff_fff0
    path.took = 0xffff_fff0
    path.handed(0x20)
    expect(path.receipt({ frontier: 0x10, timing: null, released: [], rows: [] }, 0)).toBe(true)
    expect(path.took).toBe(0x1_0000_0010)
    expect(path.receipt({ frontier: 0xffff_fff8, timing: null, released: [], rows: [] }, 0)).toBe(false)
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
    expect(path.receipt({ frontier: 100, timing, released: [], rows: [] }, 20)).toBe(true)
  })
})
