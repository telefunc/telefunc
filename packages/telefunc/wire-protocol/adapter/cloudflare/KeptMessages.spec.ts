import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { config } from '../../../node/server/serverConfig.js'
import { KeptMessages, type Place } from './KeptMessages.js'

describe("a Durable Object's kept messages", () => {
  beforeEach(() => void vi.useFakeTimers())
  afterEach(() => {
    vi.useRealTimers()
    config.broadcast = {}
  })

  function keep(kept: KeptMessages, lane: string, payload: string, scopes = [lane]): Place {
    return kept.keep(lane, { scopes, payload, info: { seq: 1, timestamp: Date.now() } })
  }

  /** What a server whose last message on each of `scopes` is at `last` missed. */
  function missed(kept: KeptMessages, last: Place, scopes: string[]) {
    const { gapped, messages, more } = kept.missed('session', new Map(scopes.map((scope) => [scope, last])))
    return { gapped, payloads: messages.map(({ payload }) => payload), more }
  }

  it('a server gets what came after its last message on the scopes it names, of all their lanes in one order', () => {
    const kept = new KeptMessages()
    const last = keep(kept, 'a', '1', ['a', 'all'])
    keep(kept, 'b', '2', ['b', 'all'])
    keep(kept, 'a', '3', ['a', 'all'])
    keep(kept, 'c', '4')
    expect(missed(kept, last, ['all'])).toEqual({ gapped: [], payloads: ['2', '3'], more: false })
    expect(missed(kept, last, ['b'])).toEqual({ gapped: [], payloads: ['2'], more: false })
    expect(missed(kept, kept.place, ['all'])).toEqual({ gapped: [], payloads: [], more: false })
  })

  it('a server that had the messages of an earlier run gets all of this one', () => {
    const earlier = new KeptMessages()
    for (const payload of ['1', '2', '3']) keep(earlier, 'a', payload)
    const kept = new KeptMessages()
    keep(kept, 'a', '4')
    expect(missed(kept, earlier.place, ['a'])).toEqual({ gapped: [], payloads: ['4'], more: false })
  })

  it('past `maxKeyMemory` the oldest of the lane go, which only those who missed them are told', () => {
    config.broadcast = { maxKeyMemory: 1_000 }
    const kept = new KeptMessages()
    const start = keep(kept, 'a', 'x')
    const places = ['1', '2', '3'].map((n) => keep(kept, 'a', n.repeat(300)))
    keep(kept, 'b', 'y')
    const first = places[0] ?? start
    expect(missed(kept, start, ['a', 'b'])).toEqual({
      gapped: ['a'],
      payloads: ['2'.repeat(300), '3'.repeat(300), 'y'],
      more: false,
    })
    expect(missed(kept, first, ['a']).gapped).toEqual([])
  })

  it('past `maxMemory` a message is not kept, and the messages before it stay', () => {
    config.broadcast = { maxMemory: 1_000 }
    const kept = new KeptMessages()
    const start = kept.place
    keep(kept, 'a', '1'.repeat(300))
    keep(kept, 'b', '2'.repeat(600))
    expect(missed(kept, start, ['a'])).toEqual({ gapped: [], payloads: ['1'.repeat(300)], more: false })
    expect(missed(kept, start, ['b'])).toEqual({ gapped: ['b'], payloads: [], more: false })
  })

  it('a message stays for `reconnectTimeout`, and is gone after twice as long once another comes', () => {
    config.broadcast = { reconnectTimeout: 1_000 }
    const kept = new KeptMessages()
    const start = kept.place
    keep(kept, 'a', '1')
    vi.advanceTimersByTime(999)
    keep(kept, 'b', '2')
    expect(missed(kept, start, ['a'])).toEqual({ gapped: [], payloads: ['1'], more: false })
    vi.advanceTimersByTime(1_001)
    keep(kept, 'b', '3')
    expect(missed(kept, start, ['a'])).toEqual({ gapped: ['a'], payloads: [], more: false })
  })

  it('a message whose sender is told that it was lost is not among them, nor is its loss', () => {
    const kept = new KeptMessages()
    const start = kept.place
    keep(kept, 'a', '1')
    kept.forget('a', keep(kept, 'a', '2'))
    expect(missed(kept, start, ['a'])).toEqual({ gapped: [], payloads: ['1'], more: false })
  })

  it('a message a server refused is a gap where a later one reached it, told once, and else comes again', () => {
    const kept = new KeptMessages()
    const before = keep(kept, 'a', '1')
    const refused = keep(kept, 'a', '2')
    const after = keep(kept, 'a', '3')
    kept.refused(['session'], refused)
    expect(missed(kept, after, ['a'])).toEqual({ gapped: ['a'], payloads: [], more: false })
    expect(missed(kept, after, ['a'])).toEqual({ gapped: [], payloads: [], more: false })
    kept.refused(['session'], refused)
    expect(missed(kept, before, ['a'])).toEqual({ gapped: [], payloads: ['2', '3'], more: false })
  })

  it('what is larger than one answer comes in several, each from where the last ended', () => {
    config.broadcast = { maxKeyMemory: '20m' }
    const kept = new KeptMessages()
    let last = kept.place
    for (const n of ['1', '2', '3']) keep(kept, 'a', n.repeat(3 * 1024 * 1024))
    const parts: string[][] = []
    for (;;) {
      const { messages, place, more } = kept.missed('session', new Map([['a', last]]))
      parts.push(messages.map(({ payload }) => String(payload).slice(0, 1)))
      last = place
      if (!more) break
    }
    expect(parts).toEqual([['1', '2'], ['3']])
  })
})
