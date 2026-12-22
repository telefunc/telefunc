import assert from 'node:assert'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { config, type BroadcastTransport } from 'telefunc'
import type { Change } from '../core/vocabulary.js'
import { ChangeFeed, Watching } from './changeFeed.js'

type Listener = (payload: string, info: { seq: number; timestamp: number }) => void

/** Two servers' transport, whose first `send()` fails before the message is sequenced, as a connection that broke. */
function failingOnce(failure: 'throws' | 'never settles') {
  const listeners = new Map<string, Set<Listener>>()
  let seq = 0
  let failed = false
  const transport: BroadcastTransport = {
    listen(key, listener) {
      const keyed = listeners.get(key) ?? new Set()
      listeners.set(key, keyed.add(listener))
      return () => keyed.delete(listener)
    },
    send(key, payload) {
      if (!failed) {
        failed = true
        if (failure === 'throws') throw new Error('connection lost')
        return new Promise(() => {})
      }
      const info = { seq: ++seq, timestamp: Date.now() }
      for (const listener of listeners.get(key) ?? []) listener(payload, info)
      return info
    },
    listenBinary: () => () => {},
    sendBinary: () => ({ seq: 0, timestamp: 0 }),
  }
  return transport
}

/** A transport whose messages the test delivers, with the sequence numbers it picks, as another server sent them;
 *  `listened`: the keys listened to now. */
function deliveredByTest() {
  const listeners = new Map<Listener, string>()
  const transport: BroadcastTransport = {
    listen(key, listener) {
      listeners.set(listener, key)
      return () => listeners.delete(listener)
    },
    listenBinary: () => () => {},
    send: () => ({ seq: 0, timestamp: 0 }),
    sendBinary: () => ({ seq: 0, timestamp: 0 }),
  }
  const deliver = (seq: number, change: Change) => {
    const payload = JSON.stringify({ origin: 'another server', changes: [change] })
    for (const listener of listeners.keys()) listener(payload, { seq, timestamp: 0 })
  }
  return { transport, deliver, listened: () => [...listeners.values()] }
}

const todo1: Change = {
  table: 'public.todos',
  kind: 'update',
  old: { id: '1', done: 'f' },
  new: { id: '1', done: 't' },
}
const todo2: Change = {
  table: 'public.todos',
  kind: 'update',
  old: { id: '2', done: 'f' },
  new: { id: '2', done: 't' },
}

/** Lets the listeners a feed stopped or replaced go. */
function nextTask() {
  return new Promise((resolve) => setTimeout(resolve, 0))
}

describe('ChangeFeed', () => {
  beforeEach(() => {
    vi.spyOn(console, 'error').mockImplementation(() => {})
  })
  afterEach(() => {
    vi.restoreAllMocks()
  })

  it('delivers a message that arrives after a later one, and a repeat of one once', () => {
    const { transport, deliver } = deliveredByTest()
    const received: Change[] = []
    new ChangeFeed(transport, 'app', (changes) => received.push(...changes)).watch(['public.todos'])
    deliver(2, todo2)
    deliver(1, todo1)
    deliver(2, todo2)
    expect(received).toEqual([todo2, todo1])
  })

  it('takes a message too far behind the latest to tell from a repeat as a change to any row', () => {
    const { transport, deliver } = deliveredByTest()
    const received: Change[] = []
    new ChangeFeed(transport, 'app', (changes) => received.push(...changes)).watch(['public.todos'])
    deliver(100, todo2)
    deliver(37, todo1)
    deliver(36, todo1)
    expect(received).toEqual([todo2, todo1, { table: 'public.todos', kind: 'unknown' }])
  })

  it('takes a lost message of every table as a schema change', () => {
    const { transport, deliver } = deliveredByTest()
    const received: Change[] = []
    new ChangeFeed(transport, 'app', (changes) => received.push(...changes)).watch(['*'])
    const everyRow: Change = { table: '*', kind: 'unknown' }
    deliver(1, everyRow)
    deliver(3, everyRow)
    expect(received).toEqual([everyRow, { table: '*', kind: 'schema' }, everyRow])
  })

  it("waits for an app transport's listener that the broker confirms later, and listens again once it refuses one", async () => {
    const confirmations: { resolve: () => void; reject: (error: Error) => void }[] = []
    /** The broker's answer to the oldest listener it hasn't answered. */
    const nextConfirmation = () => {
      const confirmation = confirmations.shift()
      assert(confirmation)
      return confirmation
    }
    // Like a broker client that holds a key from `listen()` until `unsubscribe()` let it go, a tick later, and then failed.
    const held = new Set<string>()
    const refusedError = new Error('refused')
    const releaseError = new Error('connection lost while releasing')
    const releaseErrors = vi.spyOn(console, 'error').mockImplementation(() => {})
    const transport: BroadcastTransport = {
      listen: (key) => {
        if (held.has(key)) return { unsubscribe: () => {}, opened: Promise.reject(new Error(`${key} is held`)) }
        held.add(key)
        const { promise, resolve, reject } = Promise.withResolvers<void>()
        confirmations.push({ resolve, reject })
        const unsubscribe = async () => {
          await Promise.resolve()
          held.delete(key)
          throw releaseError
        }
        return { unsubscribe, opened: promise }
      },
      listenBinary: () => () => {},
      send: () => ({ seq: 0, timestamp: 0 }),
      sendBinary: () => ({ seq: 0, timestamp: 0 }),
    }
    const feed = new ChangeFeed(transport, 'app', () => {})
    const confirmed = (watching: Watching) =>
      new Promise<void>((resolve, reject) => void Watching.confirmAll([watching], resolve, reject))
    let isConfirmed = false
    const todos = feed.watch(['public.todos'])
    void confirmed(todos).then(() => (isConfirmed = true))
    await Promise.resolve()
    expect([isConfirmed, todos.isConfirmed]).toEqual([false, false])
    nextConfirmation().resolve()
    await vi.waitFor(() => expect(isConfirmed).toBe(true))
    expect(feed.watch(['public.todos']).isConfirmed).toBe(true)

    const refused = confirmed(feed.watch(['public.notes']))
    nextConfirmation().reject(refusedError)
    await expect(refused).rejects.toHaveProperty('cause', refusedError)
    const again = confirmed(feed.watch(['public.notes']))
    nextConfirmation().resolve()
    await expect(again).resolves.toBeUndefined()
    // The refusal, reported as any Broadcast subscription's, and the failed release.
    expect(releaseErrors).toHaveBeenCalledTimes(2)
    expect(releaseErrors.mock.calls[0]?.[0]).toBeTruthy()
    expect(releaseErrors.mock.calls[1]?.[0]).toBe(releaseError)
    releaseErrors.mockRestore()
  })

  it('receives the messages of a transport replacing another, numbered anew, once listened to again', async () => {
    const [first, second] = [deliveredByTest(), deliveredByTest()]
    config.broadcast.transport = first.transport
    const received: Change[] = []
    const feed = new ChangeFeed(undefined, 'app', (changes) => received.push(...changes))
    feed.watch(['public.todos'])
    first.deliver(1, todo1)
    first.deliver(2, todo2)
    config.broadcast.transport = second.transport
    await nextTask()
    feed.watch(['public.todos'])
    second.deliver(1, todo1)
    second.deliver(2, todo2)
    expect(received).toEqual([todo1, todo2, { table: 'public.todos', kind: 'unknown' }, todo1, todo2])
  })

  it('stops listening to a table once nothing holds it, as losing no message, and to the schema never', async () => {
    const { transport, listened } = deliveredByTest()
    const received: Change[] = []
    const feed = new ChangeFeed(transport, 'app', (changes) => received.push(...changes))
    const [first, second] = [feed.watch(['*', 'public.todos']), feed.watch(['*', 'public.todos'])]
    first.release()
    first.release()
    await nextTask()
    expect(listened()).toEqual(['@telefunc/live:app:*', '@telefunc/live:app:public.todos'])
    second.release()
    await nextTask()
    expect(listened()).toEqual(['@telefunc/live:app:*'])
    feed.watch(['public.todos'])
    await nextTask()
    expect(listened()).toEqual(['@telefunc/live:app:*', '@telefunc/live:app:public.todos'])
    expect(received).toEqual([])
  })

  for (const failure of ['throws', 'never settles'] as const) {
    it(`sends a change again once its publish ${failure}`, { timeout: 20_000 }, async () => {
      const transport = failingOnce(failure)
      const received: Change[] = []
      const writer = new ChangeFeed(transport, 'app', () => {})
      const reader = new ChangeFeed(transport, 'app', (changes) => received.push(...changes))
      reader.watch(['public.todos'])
      const start = performance.now()
      writer.publish([todo1])
      writer.publish([todo2])
      await vi.waitFor(() => expect(received).toEqual([todo1, todo2]), { timeout: 15_000 })
      // A publish that never settles is given up on after 10 s.
      if (failure === 'never settles') expect(performance.now() - start).toBeGreaterThanOrEqual(10_000 - 5)
    })
  }
})
