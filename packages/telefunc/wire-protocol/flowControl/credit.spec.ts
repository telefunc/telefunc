import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'

import type { CreditOwner, Urgency } from './credit.js'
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
function makeFlow() {
  const selfTime = new SelfTime()
  const emit: Emit = {
    windowCalls: [],
    urgencies: [],
    demands: [],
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
  // Fitted to the default replay buffers, which allow the largest window either way.
  flow.send.capWindow(CREDIT_WINDOW_MAX_BYTES)
  flow.receive.capWindow(CREDIT_WINDOW_MAX_BYTES)
  return { emit, flow }
}
/** A channel's credit, both ways. */
type Flow = { send: SendCredit; receive: ReceiveCredit }

/** The byte axis of a demand. */
const BYTES = 1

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
    flow.receive.onDemand(BYTES, Infinity)
    flow.receive.onConsumed(CREDIT_WINDOW_INITIAL_BYTES)
    flow.receive.onDemand(BYTES, Infinity)
    expect(flow.receive.byteWindow).toBe(CREDIT_WINDOW_INITIAL_BYTES * 2)
    emit.windowCalls.length = 0

    const newQuarter = Math.floor((CREDIT_WINDOW_INITIAL_BYTES * 2) / 4)
    flow.receive.onConsumed(newQuarter - 1)
    expect(emit.windowCalls).toHaveLength(0)
    flow.receive.onConsumed(1)
    expect(emit.windowCalls).toEqual([CREDIT_WINDOW_INITIAL_BYTES + newQuarter + CREDIT_WINDOW_INITIAL_BYTES * 2])
  })
})

describe('ReceiveCredit — demand', () => {
  // The sender's credit ran out and it read two thirds of the window within the sender's round trip: the window, not
  // the path, holds the channel back.
  it('doubles a window read two thirds of within the round trip, and grants it at once', () => {
    const { flow, emit } = makeFlow()
    flow.receive.attach()
    vi.advanceTimersByTime(10)
    flow.receive.onReceived(Math.ceil((CREDIT_WINDOW_INITIAL_BYTES * 2) / 3))
    flow.receive.onDemand(BYTES, 10)
    expect(flow.receive.byteWindow).toBe(CREDIT_WINDOW_INITIAL_BYTES * 2)
    expect(emit.urgencies.at(-1)).toBe('urgent-flow-control')
  })

  it('keeps a window the round trip read little of', () => {
    const { flow, emit } = makeFlow()
    flow.receive.attach()
    emit.windowCalls.length = 0
    vi.advanceTimersByTime(10)
    flow.receive.onReceived(100)
    flow.receive.onDemand(BYTES, 10)
    expect(flow.receive.byteWindow).toBe(CREDIT_WINDOW_INITIAL_BYTES)
    expect(emit.windowCalls).toHaveLength(0)
  })

  // Eventually growth stops at the cap so per-channel memory is bounded.
  it('byte-window growth caps at CREDIT_WINDOW_MAX_BYTES', () => {
    const { flow } = makeFlow()
    while (flow.receive.byteWindow < CREDIT_WINDOW_MAX_BYTES) {
      flow.receive.onConsumed(flow.receive.byteWindow)
      flow.receive.onDemand(BYTES, Infinity)
    }
    expect(flow.receive.byteWindow).toBe(CREDIT_WINDOW_MAX_BYTES)
  })
})

describe('SendCredit — demand', () => {
  it('demands once per grant, as its credit runs out', () => {
    const { flow, emit } = makeFlow()
    flow.send.decrement(CREDIT_WINDOW_INITIAL_BYTES)
    flow.send.decrement(1)
    expect(emit.demands).toEqual([BYTES])
    flow.send.onPeerGrant(CREDIT_WINDOW_INITIAL_BYTES + 1, 1_000)
    flow.send.decrement(1)
    expect(emit.demands).toEqual([BYTES, BYTES])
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
