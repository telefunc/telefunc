import { afterEach, describe, expect, it, vi } from 'vitest'
import { config } from '../../../node/server/serverConfig.js'
import { KeptMessages, type Place } from './KeptMessages.js'

describe("a Durable Object's kept messages", () => {
  afterEach(() => {
    vi.useRealTimers()
    config.broadcast = {}
  })

  function keep(kept: KeptMessages, lane: string, payload: string, scopes = [lane]): Place {
    return kept.keep(lane, { scopes, payload, info: { seq: 1, timestamp: Date.now() } })
  }

  /** What a server whose last message on each of `scopes` is at `last` missed. */
  function missed(kept: KeptMessages, last: Place, scopes: string[]) {
    const { gapped, messages, more } = kept.missed(new Map(scopes.map((scope) => [scope, last])), false)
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
    vi.useFakeTimers()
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

  it('what is larger than one answer comes in several, each from where the last ended', () => {
    config.broadcast = { maxKeyMemory: '20m' }
    const kept = new KeptMessages()
    let last = kept.place
    const sent = ['1', '2', '3']
    for (const n of sent) keep(kept, 'a', n.repeat(3 * 1024 * 1024))
    const heard: string[] = []
    for (let part = 0; part < sent.length; part++) {
      const { messages, place, more } = kept.missed(new Map([['a', last]]), false)
      expect(place.at).toBeGreaterThan(last.at)
      for (const { payload } of messages) heard.push(String(payload).slice(0, 1))
      if (!more) {
        expect(part).toBeGreaterThan(0)
        expect(heard).toEqual(sent)
        return
      }
      last = place
    }
    throw new Error('The last part never came')
  })
})
