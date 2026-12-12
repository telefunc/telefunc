import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'

import { BYTES_AXIS, type CreditOwner, type Urgency } from './credit.js'
import { ReceiveCredit } from './ReceiveCredit.js'
import { SelfTime } from './SelfTime.js'
import { SendCredit } from './SendCredit.js'
import { CREDIT_WINDOW_INITIAL_BYTES, CREDIT_WINDOW_MAX_BYTES } from '../constants.js'

beforeEach(() => vi.useFakeTimers({ now: 1_000_000 }))
afterEach(() => vi.useRealTimers())

// Lets the credit's pending microtasks settle before the next assertion: a released waiter reaches the
// `decrement` promise through more than one hop, so one `Promise.resolve()` isn't enough.
async function flushMicrotasks(): Promise<void> {
  for (let i = 0; i < 6; i++) await Promise.resolve()
}

/** The owner both credits share: the byte limit each grant would carry as its receipt goes, and the demands. */
type Emit = CreditOwner & { windowCalls: number[]; urgencies: Urgency[]; demands: number[] }
function makeFlow({ rideMs = 0, batchHoldMs = 0 } = {}) {
  const selfTime = new SelfTime()
  const emit: Emit = {
    windowCalls: [],
    urgencies: [],
    demands: [],
    rideMs: () => rideMs,
    batchHoldMs: () => batchHoldMs,
    grant(urgency) {
      emit.urgencies.push(urgency)
      emit.windowCalls.push(flow.receive.limits().byteLimit)
    },
    demand(axes) {
      emit.demands.push(axes)
    },
  }
  const flow: Flow = {
    send: new SendCredit({ owner: emit, selfTime }),
    receive: new ReceiveCredit({ owner: emit, selfTime }),
  }
  // Capped at the largest window either way.
  flow.send.capWindow(CREDIT_WINDOW_MAX_BYTES)
  flow.receive.capWindow(CREDIT_WINDOW_MAX_BYTES)
  return { emit, flow }
}
/** A channel's credit, both ways. */
type Flow = { send: SendCredit; receive: ReceiveCredit }

describe('SendCredit', () => {
  // The advertised value starts at INITIAL — pessimistic until the peer's BDP
  // estimator decides to grow. Both sides agree on this initial floor.
  it('initial window equals CREDIT_WINDOW_INITIAL_BYTES', () => {
    const { flow } = makeFlow()
    expect(flow.receive.byteWindow).toBe(CREDIT_WINDOW_INITIAL_BYTES)
  })

  // Decrement with credit remaining returns void → caller's `await` resolves
  // synchronously (one microtask), no real wait. This is the fast path.
  it('decrement returns void when credit remains', () => {
    const { flow } = makeFlow()
    expect(flow.send.decrement(1024)).toBeUndefined()
  })

  // Once a send uses up the credit, `decrement` returns a Promise, so the caller's next `await` waits for the peer's
  // grant. The gate is `isOutOfCredit`: using up exactly the last byte blocks too.
  it('decrement returns a Promise once credit is depleted', () => {
    const { flow } = makeFlow()
    expect(flow.send.decrement(CREDIT_WINDOW_INITIAL_BYTES - 1)).toBeUndefined()
    const gate = flow.send.decrement(1) // drains the final byte to 0
    expect(gate).toBeInstanceOf(Promise)
  })
})

describe('ReceiveCredit — consumption (byte axis)', () => {
  // Below the W/4 threshold: tick the counter but grant nothing.
  it('does not grant below the W/4 threshold', () => {
    const { flow, emit } = makeFlow()
    const sub = Math.floor(CREDIT_WINDOW_INITIAL_BYTES / 4) - 1
    flow.receive.onConsumed(sub)
    expect(emit.windowCalls).toHaveLength(0)
  })

  // At the threshold, grant the window. Counter resets so the next refresh
  // requires another W/4 of consumption.
  it('grants at the W/4 threshold and resets the counter', () => {
    const { flow, emit } = makeFlow()
    const quarter = Math.floor(CREDIT_WINDOW_INITIAL_BYTES / 4)
    flow.receive.onConsumed(quarter)
    expect(emit.windowCalls).toEqual([quarter + CREDIT_WINDOW_INITIAL_BYTES])
    flow.receive.onConsumed(quarter - 1)
    expect(emit.windowCalls).toEqual([quarter + CREDIT_WINDOW_INITIAL_BYTES])
  })

  // Counter accumulates across calls.
  it('grants once the cumulative quarter is reached across multiple calls', () => {
    const { flow, emit } = makeFlow()
    const quarter = Math.floor(CREDIT_WINDOW_INITIAL_BYTES / 4)
    const chunk = Math.floor(quarter / 4)
    flow.receive.onConsumed(chunk)
    flow.receive.onConsumed(chunk)
    flow.receive.onConsumed(chunk)
    expect(emit.windowCalls).toHaveLength(0)
    flow.receive.onConsumed(chunk + 4)
    expect(emit.windowCalls).toEqual([4 * chunk + 4 + CREDIT_WINDOW_INITIAL_BYTES])
  })

  it('byte-refresh threshold scales with the adaptive window', () => {
    const { flow, emit } = makeFlow()
    flow.receive.onReceived(CREDIT_WINDOW_INITIAL_BYTES)
    vi.advanceTimersByTime(30)
    flow.receive.onConsumed(CREDIT_WINDOW_INITIAL_BYTES)
    // Three 20 ms rounds consume twice the initial window at this rate.
    flow.receive.onDemand(BYTES_AXIS, 20)
    expect(flow.receive.byteWindow).toBe(CREDIT_WINDOW_INITIAL_BYTES * 2)
    emit.windowCalls.length = 0

    const newQuarter = Math.floor((CREDIT_WINDOW_INITIAL_BYTES * 2) / 4)
    flow.receive.onConsumed(newQuarter - 1)
    expect(emit.windowCalls).toHaveLength(0)
    flow.receive.onConsumed(1)
    expect(emit.windowCalls).toEqual([CREDIT_WINDOW_INITIAL_BYTES + newQuarter + CREDIT_WINDOW_INITIAL_BYTES * 2])
  })
})

describe('ReceiveCredit — window cap', () => {
  it('grants no more than a window capped below the initial one, from its first grant', () => {
    const owner: CreditOwner = { grant() {}, demand() {}, rideMs: () => 0 }
    const receive = new ReceiveCredit({ owner, selfTime: new SelfTime() })
    receive.capWindow(1024 * 1024)
    expect(receive.limits().byteLimit).toBe(1024 * 1024)
  })
})

describe('ReceiveCredit — demand', () => {
  // 1 MiB consumed in the sender's 10 ms round trip: three rounds of it are 3 MiB.
  it('grows a window to what three rounds consume, and grants it at once', () => {
    const { flow, emit } = makeFlow()
    flow.receive.attach()
    flow.receive.onReceived(1024 * 1024)
    vi.advanceTimersByTime(10)
    flow.receive.onConsumed(1024 * 1024)
    flow.receive.onDemand(BYTES_AXIS, 10)
    expect(flow.receive.byteWindow).toBe(3 * 1024 * 1024)
    expect(emit.urgencies.at(-1)).toBe('urgent-flow-control')
  })

  // 400 messages in a round: the message window would run out first once bytes are granted.
  it('grows the message window with the byte window where a round consumes past it', () => {
    const { flow } = makeFlow()
    flow.receive.attach()
    for (let i = 0; i < 400; i++) flow.receive.onReceived(1024)
    vi.advanceTimersByTime(10)
    for (let i = 0; i < 400; i++) flow.receive.onConsumed(1024)
    flow.receive.onDemand(BYTES_AXIS, 10)
    expect(flow.receive.msgWindow).toBe(1_200)
  })

  it('takes the message window with a byte window that grows to the messages it holds', () => {
    const { flow } = makeFlow()
    flow.receive.attach()
    for (let i = 0; i < 30; i++) flow.receive.onReceived(64 * 1024)
    vi.advanceTimersByTime(5)
    for (let i = 0; i < 30; i++) flow.receive.onConsumed(64 * 1024)
    flow.receive.onDemand(BYTES_AXIS, 10)
    expect(flow.receive.msgWindow).toBe(180)
  })

  it('keeps a window the round trip read little of, and grants nothing the sender has', () => {
    const { flow, emit } = makeFlow()
    flow.receive.attach()
    emit.windowCalls.length = 0
    vi.advanceTimersByTime(10)
    flow.receive.onReceived(CREDIT_WINDOW_INITIAL_BYTES)
    flow.receive.onConsumed(100)
    flow.receive.onDemand(BYTES_AXIS, 10)
    expect(flow.receive.byteWindow).toBe(CREDIT_WINDOW_INITIAL_BYTES)
    expect(emit.windowCalls).toHaveLength(0)
  })

  // 1 MiB left lasts 200 ms at the 512 KiB per 100 ms consumed, short of a 2.5 s ride; 96 messages left aren't short.
  it.each([
    [0, 'flow-control'],
    [1_250, 'acknowledgement'],
  ] as const)(
    'a grant the sender would run out of bytes before, with a batch POST hold of %i ms, goes as %s',
    (batchHoldMs, urgency) => {
      const { flow, emit } = makeFlow({ rideMs: 2_500, batchHoldMs })
      flow.receive.attach()
      for (let i = 0; i < 4; i++) flow.receive.onReceived(256 * 1024)
      vi.advanceTimersByTime(100)
      flow.receive.onConsumed(256 * 1024)
      flow.receive.onConsumed(256 * 1024)
      expect(emit.urgencies).toEqual([urgency])
      expect(flow.receive.byteWindow).toBe(CREDIT_WINDOW_INITIAL_BYTES)
      flow.receive.onDemand(BYTES_AXIS, Number.POSITIVE_INFINITY)
      expect(emit.urgencies).toEqual([urgency, 'urgent-flow-control'])
    },
  )

  // With no round to size it by, a byte window the sender ran out of doubles once two thirds of it were consumed.
  it('doubles a byte window the sender ran out of on a path with no round', () => {
    const { flow, emit } = makeFlow({ rideMs: 5_000 })
    flow.receive.attach()
    for (let i = 0; i < 32; i++) flow.receive.onReceived(64 * 1024)
    vi.advanceTimersByTime(10_000)
    for (let i = 0; i < 32; i++) flow.receive.onConsumed(64 * 1024)
    flow.receive.onDemand(BYTES_AXIS, Number.POSITIVE_INFINITY)
    expect(flow.receive.byteWindow).toBe(2 * CREDIT_WINDOW_INITIAL_BYTES)
    expect(emit.urgencies.at(-1)).toBe('urgent-flow-control')
  })

  // Two 1 MiB messages in 5 ms would run through the 100 granted before a 5 s ride: messages grow, bytes don't.
  it('grows only the message window where the sender would run out of messages, all its bytes consumed', () => {
    const { flow, emit } = makeFlow({ rideMs: 5_000 })
    flow.receive.attach()
    flow.receive.onReceived(1024 * 1024)
    flow.receive.onReceived(1024 * 1024)
    vi.advanceTimersByTime(5)
    flow.receive.onConsumed(1024 * 1024)
    flow.receive.onConsumed(1024 * 1024)
    expect(emit.urgencies.at(-1)).toBe('urgent-flow-control')
    expect(flow.receive.msgWindow).toBeGreaterThan(100)
    expect(flow.receive.byteWindow).toBe(CREDIT_WINDOW_INITIAL_BYTES)
  })

  // 30 messages a second run through the initial 100 in 3.3 s, before a grant that rides in 5 s reaches the sender.
  it('grants at once, the window grown past a ride, where the sender would run out before a grant that rides', () => {
    const { flow, emit } = makeFlow({ rideMs: 5_000 })
    for (let i = 0; i < 25; i++) {
      flow.receive.onReceived(100)
      flow.receive.onConsumed(100)
      vi.advanceTimersByTime(33)
    }
    expect(emit.urgencies).toEqual(['urgent-flow-control'])
    expect(flow.receive.msgWindow).toBeGreaterThan(5 * 30)
  })

  it("a demand ahead of the data it was granted stays till a grant past it goes, so the next grant doesn't ride", () => {
    const { flow, emit } = makeFlow({ rideMs: 2_500 })
    flow.receive.attach()
    vi.advanceTimersByTime(10_000)
    flow.receive.onDemand(BYTES_AXIS, Number.POSITIVE_INFINITY)
    flow.receive.onReceived(CREDIT_WINDOW_INITIAL_BYTES)
    flow.receive.onConsumed(CREDIT_WINDOW_INITIAL_BYTES / 4)
    expect(emit.urgencies).toEqual(['urgent-flow-control', 'urgent-flow-control'])
  })

  // Eventually growth stops at the cap so per-channel memory is bounded.
  it('byte-window growth caps at CREDIT_WINDOW_MAX_BYTES', () => {
    const { flow } = makeFlow()
    while (flow.receive.byteWindow < CREDIT_WINDOW_MAX_BYTES) {
      flow.receive.onReceived(flow.receive.byteWindow)
      flow.receive.onConsumed(flow.receive.byteWindow)
      flow.receive.onDemand(BYTES_AXIS, 10)
    }
    expect(flow.receive.byteWindow).toBe(CREDIT_WINDOW_MAX_BYTES)
  })
})

describe('ReceiveCredit — demand after a quiet spell', () => {
  const MiB = 1024 * 1024
  const FRAME = 64 * 1024

  /** A sender on a path of `rtt` ms sends `total` bytes in 64 KiB frames: each round, what its credit allowed at the
   *  round's start (a grant reaches it a round later), asking at the round's end where it ran out. The receiver
   *  consumes each frame `hold` ms after it arrives and acknowledges once a second. Returns the rounds it took, the
   *  byte window after each ask, in MiB, and the largest byte window granted. */
  function transfer(flow: Flow, emit: Emit, { total, rtt, hold = 0 }: Transfer) {
    const due: number[] = []
    const windows: number[] = []
    let sent = 0
    let widest = flow.receive.byteWindow
    const consumeDue = () => {
      while ((due[0] ?? Number.POSITIVE_INFINITY) <= performance.now()) {
        due.shift()
        flow.receive.onConsumed(FRAME)
        widest = Math.max(widest, flow.receive.byteWindow)
      }
    }
    for (let round = 1; round <= 400; round++) {
      const limit = emit.windowCalls.at(-1) ?? CREDIT_WINDOW_INITIAL_BYTES
      while (sent + FRAME <= Math.min(limit, total)) {
        sent += FRAME
        flow.receive.onReceived(FRAME)
        due.push(performance.now() + hold)
      }
      for (let t = 0; t < rtt; t++) {
        consumeDue()
        if (performance.now() % 1_000 === 0) flow.receive.acknowledge()
        vi.advanceTimersByTime(1)
      }
      consumeDue()
      if (sent === total) return { rounds: round, windows, widest }
      flow.receive.onDemand(BYTES_AXIS, rtt)
      windows.push(flow.receive.byteWindow / MiB)
      widest = Math.max(widest, flow.receive.byteWindow)
    }
    throw new Error('the transfer never ended')
  }
  type Transfer = { total: number; rtt: number; hold?: number }

  // Each 50 ms round consumes the window the round began with: three of them are 6, 18 and 54 MiB, then the cap.
  it.each([0, 1_000, 10_000])('ramps from the first ask after %i ms of quiet after its attach', (quiet) => {
    const { flow, emit } = makeFlow()
    flow.receive.attach()
    vi.advanceTimersByTime(quiet)
    const { rounds, windows } = transfer(flow, emit, { total: 64 * MiB, rtt: 50 })
    expect(windows).toEqual([6, 18, 54])
    expect(rounds).toBe(4)
  })

  it('ramps from the first ask after a small message and 10 s of heartbeats', () => {
    const { flow, emit } = makeFlow()
    flow.receive.attach()
    flow.receive.onReceived(100)
    flow.receive.onConsumed(100)
    for (let i = 0; i < 2; i++) {
      vi.advanceTimersByTime(5_000)
      flow.receive.acknowledge()
    }
    const { rounds, windows } = transfer(flow, emit, { total: 64 * MiB, rtt: 50 })
    expect(windows).toEqual([6, 18, 54])
    expect(rounds).toBe(4)
  })

  // No heartbeat came: the first ask, a round after the transfer began, starts the sample.
  it('ramps after a small message and a quiet spell shorter than a heartbeat', () => {
    const { flow, emit } = makeFlow()
    flow.receive.attach()
    flow.receive.onReceived(100)
    flow.receive.onConsumed(100)
    vi.advanceTimersByTime(900)
    expect(transfer(flow, emit, { total: 64 * MiB, rtt: 50 }).rounds).toBeLessThanOrEqual(5)
  })

  // 2 MiB in 500 ms is 600 KiB in three 50 ms rounds: the initial window already holds that. Its sender asks with the
  // frames unconsumed, and they are consumed at once.
  it('keeps the window of a receiver that consumes each frame 500 ms after it arrives', () => {
    const { flow, emit } = makeFlow()
    flow.receive.attach()
    expect(transfer(flow, emit, { total: 16 * MiB, rtt: 50, hold: 500 }).widest).toBe(CREDIT_WINDOW_INITIAL_BYTES)
  })

  // Its listener holds the frame across two heartbeats and is done at 1,200 ms: 2 MiB in three 700 ms rounds.
  it('keeps the sample across heartbeats while a frame that arrived waits on its listener', () => {
    const { flow, emit } = makeFlow()
    flow.receive.attach()
    flow.receive.onReceived(2 * MiB)
    flow.receive.onDemand(BYTES_AXIS, 700)
    vi.advanceTimersByTime(100)
    flow.receive.acknowledge()
    vi.advanceTimersByTime(1_000)
    flow.receive.acknowledge()
    vi.advanceTimersByTime(100)
    flow.receive.onConsumed(2 * MiB)
    expect(flow.receive.byteWindow).toBe(3_670_016)
    expect(emit.windowCalls.at(-1)).toBe(5_767_168)
    expect(emit.urgencies.at(-1)).toBe('urgent-flow-control')
  })
})

describe('SendCredit — demand', () => {
  it('demands once per grant, as its credit runs out', () => {
    const { flow, emit } = makeFlow()
    flow.send.decrement(CREDIT_WINDOW_INITIAL_BYTES)
    flow.send.decrement(1)
    expect(emit.demands).toEqual([BYTES_AXIS])
    flow.send.onPeerGrant(CREDIT_WINDOW_INITIAL_BYTES + 1, 1_000)
    flow.send.decrement(1)
    expect(emit.demands).toEqual([BYTES_AXIS, BYTES_AXIS])
  })
})

describe('SendCredit — shutdown', () => {
  // Channel close: anyone blocked on credit must be released so their Promise
  // settles (lets the caller observe the closed state via the surrounding
  // error path). A stuck await here would leak a hang.
  it('shutdown releases all blocked senders', async () => {
    const { flow } = makeFlow()
    flow.send.decrement(CREDIT_WINDOW_INITIAL_BYTES)
    const gates = [flow.send.decrement(100), flow.send.decrement(100)]
    for (const g of gates) expect(g).toBeInstanceOf(Promise)

    const resolved: boolean[] = [false, false]
    gates.forEach((g, i) => {
      void (g as Promise<void>).then(() => {
        resolved[i] = true
      })
    })

    flow.send.shutdown()
    await flushMicrotasks()
    expect(resolved).toEqual([true, true])
  })
})
