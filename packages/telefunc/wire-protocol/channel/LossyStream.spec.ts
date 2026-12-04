// A channel's lossy sends on a link that carries one value each 10 ms, on a controlled clock.

import { afterEach, beforeEach, expect, test, vi } from 'vitest'
import { LossyStream, RoomWakes, type LossyPath } from './LossyStream.js'

beforeEach(() => vi.useFakeTimers({ now: 0, toFake: ['performance', 'setTimeout', 'clearTimeout'] }))
afterEach(() => vi.useRealTimers())

type Value = { id: number; sentAt: number }

/** A stream on a link free again 10 ms after it took a value, whose values fall behind once they waited past 300 ms,
 *  and the values it delivered, with when. */
function streamOnLink() {
  const delivered: { id: number; lag: number }[] = []
  let freeAt = 0
  let wakes: (() => void)[] = []
  const path: LossyPath = {
    takes: () => performance.now() >= freeAt,
    fallsBehind: (_bytes, oldestAt, now) => now - oldestAt > 300,
    wakeOnRoom: (wake) => {
      if (wakes.push(wake) > 1) return
      setTimeout(() => {
        const woken = wakes
        wakes = []
        for (const each of woken) each()
      }, freeAt - performance.now())
    },
  }
  const stream = new LossyStream<Value>({
    path: () => path,
    hand: ({ id, sentAt }) => {
      delivered.push({ id, lag: performance.now() - sentAt })
      freeAt = performance.now() + 10
    },
    hold: () => {},
    letGo: () => {},
    dropReplaceable: () => {},
    outOfCredit: () => false,
    bytes: () => 1,
  })
  let nextId = 0
  const send = () => stream.send({ id: nextId++, sentAt: performance.now() })
  return { delivered, send }
}

test('bursts the link drains deliver every value in order', () => {
  const { delivered, send } = streamOnLink()
  // Ten values each half second: 100 ms of the link's.
  for (let burst = 0; burst < 4; burst++) {
    for (let i = 0; i < 10; i++) send()
    vi.advanceTimersByTime(500)
  }
  expect(delivered.map(({ id }) => id)).toEqual(Array.from({ length: 40 }, (_, i) => i))
})

test('a producer at the link rate behind a 250 ms backlog skips to its newest value', () => {
  const { delivered, send } = streamOnLink()
  // 250 ms of the link's at once, then a value each 10 ms, which the link carries as fast as it comes.
  for (let i = 0; i < 25; i++) send()
  for (let t = 0; t < 2_000; t += 10) {
    vi.advanceTimersByTime(10)
    send()
  }
  vi.advanceTimersByTime(10)
  expect(delivered.length).toBeLessThan(25 + 200)
  // The newest value arrives, and those of the last second within 10 ms of their send.
  const late = delivered.filter(({ id }) => id >= 25 + 100)
  expect(late.at(-1)?.id).toBe(25 + 200 - 1)
  expect(Math.max(...late.map(({ lag }) => lag))).toBeLessThanOrEqual(10)
})

test('streams waiting on one path take its room in turns', () => {
  const wakes = new RoomWakes()
  let room = 0
  const delivered: string[] = []
  const path: LossyPath = {
    takes: () => room > 0 && room-- > 0,
    fallsBehind: () => false,
    wakeOnRoom: (wake) => void wakes.add(wake, 0),
  }
  const streamOf = (name: string) =>
    new LossyStream<number>({
      path: () => path,
      hand: () => delivered.push(name),
      hold: () => {},
      letGo: () => {},
      dropReplaceable: () => {},
      outOfCredit: () => false,
      bytes: () => 1,
    })
  // A stream with a standing backlog, which sends again after each turn, and one with a value that waits behind it.
  const backlogged = streamOf('backlogged')
  for (let i = 0; i < 5; i++) backlogged.send(i)
  streamOf('waiting').send(0)
  for (let i = 0; i < 3; i++) {
    room = 1
    wakes.wakeAll()
    backlogged.send(5 + i)
  }
  expect(delivered).toEqual(['backlogged', 'waiting', 'backlogged'])
})
