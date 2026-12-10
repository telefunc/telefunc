import { afterEach, describe, expect, it, vi } from 'vitest'
import { PresenceTick } from './PresenceTick.js'

afterEach(() => vi.useRealTimers())

describe('PresenceTick', () => {
  it('flushes at the end of the turn it is first due in, then at most once per 33 ms, on one timer, none when idle', async () => {
    vi.useFakeTimers()
    const flushedAt: number[] = []
    const start = Date.now()
    const tick = new PresenceTick(() => flushedAt.push(Date.now() - start))
    let mostTimers = 0
    // A 120 Hz pointer for 100 ms.
    for (let at = 0; at < 100; at += 8) {
      tick.due()
      tick.due()
      mostTimers = Math.max(mostTimers, vi.getTimerCount())
      await vi.advanceTimersByTimeAsync(8)
    }
    await vi.advanceTimersByTimeAsync(100)
    expect({ flushedAt, mostTimers, idleTimers: vi.getTimerCount() }).toEqual({
      flushedAt: [0, 33, 66, 99],
      mostTimers: 1,
      idleTimers: 0,
    })
  })
})
