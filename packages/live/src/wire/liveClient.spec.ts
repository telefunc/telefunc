// Both halves of the wire as telefunc runs them: the server's replacer sends a `LiveCell`, and the page's reviver
// revives it, over a channel in memory. Each `callAgain()` is a new call of the telefunction.

import assert from 'node:assert'
import { mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { QueryClient, QueryObserver } from '@tanstack/query-core'
import Database from 'better-sqlite3'
import { eq } from 'drizzle-orm'
import { drizzle } from 'drizzle-orm/better-sqlite3'
import { integer, sqliteTable } from 'drizzle-orm/sqlite-core'
import { afterAll, describe, expect, it, onTestFinished, vi } from 'vitest'
import { config as serverConfig } from 'telefunc'
import type { BroadcastTransport, ServerReplacerContext } from 'telefunc'
import { Abort, NetworkError, config as clientConfig } from 'telefunc/client'
import type { ClientReviverContext } from 'telefunc/client'
import { derived, type Live, LiveCell, type LiveSource } from '../live/live.js'
import { REFETCH_WINDOW } from '../live/refetcher.js'
import { readLive } from '../engine/liveQuery.js'
import { liveDrizzle } from '../orm/drizzle/sqlite.js'
import { EXTENSION_NAME } from './shared.js'
import { refusingContext } from '../test/replacerContext.js'
import { inRequest } from '../test/requestStore.js'

// The page's config: in Node, `telefunc/client` has none.
vi.mock('telefunc/client', async (importOriginal) => ({
  ...(await importOriginal<object>()),
  config: { extensions: [] },
}))
await import('./server.js')
await import('./client.js')
const { watch } = await import('../integrations/tanstack-query/watch.js')
const liveReplacer = onlyResponseType(extensionOf(serverConfig.extensions))
const liveReviver = onlyResponseType(extensionOf(clientConfig.extensions))

function extensionOf<E extends { name: string }>(extensions: E[]): E {
  const extension = extensions.find((extension) => extension.name === EXTENSION_NAME)
  assert(extension)
  return extension
}

/** The one response type an extension registers. */
function onlyResponseType<T>({ responseTypes }: { responseTypes?: T[] }): T {
  const [only, ...others] = responseTypes ?? []
  assert(only)
  assert(others.length === 0)
  return only
}

/** A channel in memory: what the server sends reaches the page's listeners, and both ends see it close. */
class MemoryChannel {
  readonly id = crypto.randomUUID()
  private readonly listeners = new Set<() => void>()
  private readonly closeCallbacks = new Set<(err: Error | null) => void>()
  private readonly disconnectCallbacks = new Set<() => void>()
  private readonly reconnectCallbacks = new Set<() => void>()
  isClosed = false
  send = async () => {
    for (const listener of [...this.listeners]) listener()
  }
  listen = (listener: () => void, opts?: { signal?: AbortSignal }) => add(this.listeners, listener, opts?.signal)
  onClose = (callback: (err: Error | null) => void, opts?: { signal?: AbortSignal }) =>
    add(this.closeCallbacks, callback, opts?.signal)
  /** Open from the start. */
  onOpen = (callback: () => void) => callback()
  onDisconnect = (callback: () => void, opts?: { signal?: AbortSignal }) =>
    add(this.disconnectCallbacks, callback, opts?.signal)
  onReconnect = (callback: () => void, opts?: { signal?: AbortSignal }) =>
    void add(this.reconnectCallbacks, callback, opts?.signal)
  close = async () => this.end(null)
  abort = (abortValue: unknown) => this.end(Abort(abortValue))
  disconnect() {
    for (const callback of [...this.disconnectCallbacks]) callback()
  }
  reconnect() {
    for (const callback of [...this.reconnectCallbacks]) callback()
  }
  end(err: Error | null = new Error('Connection lost')) {
    if (this.isClosed) return
    this.isClosed = true
    for (const callback of [...this.closeCallbacks]) callback(err)
    this.listeners.clear()
    this.closeCallbacks.clear()
    this.reconnectCallbacks.clear()
  }
}

function add<F>(set: Set<F>, callback: F, signal: AbortSignal | undefined): () => void {
  set.add(callback)
  const remove = () => set.delete(callback)
  signal?.addEventListener('abort', remove)
  return remove
}

/** A server whose telefunction returns a `Live` of `version`, which each `write()` increments, and the page calling it. */
function app() {
  const channels = new Map<string, MemoryChannel>()
  const watchers = new Set<() => void>()
  const source: LiveSource = {
    subscribe(onStale) {
      watchers.add(onStale)
      return () => watchers.delete(onStale)
    },
    release() {},
  }
  const serverContext = {
    createChannel() {
      const channel = new MemoryChannel()
      channels.set(channel.id, channel)
      return channel
    },
    isRoot: true,
  } as unknown as ServerReplacerContext
  const state = {
    version: 0,
    calls: 0,
    /** The page's `callAgain()`: by default, a new call. */
    callAgain: (_opts: { signal: AbortSignal }): Promise<unknown> => Promise.resolve(call()),
    signals: [] as AbortSignal[],
    forgotten: 0,
    channels,
    watchers,
    write() {
      state.version++
      for (const onStale of [...watchers]) onStale()
    },
  }
  const pageContext = {
    createChannel: ({ channelId }: { channelId: string }) => channels.get(channelId),
    // The client passes the signal aborting its refetch.
    callAgain: ({ signal }: { signal?: AbortSignal } = {}) => {
      assert(signal)
      state.signals.push(signal)
      return state.callAgain({ signal })
    },
  } as unknown as ClientReviverContext
  /** Sends `live` as the response of a call does. */
  function send(live: Live<unknown>) {
    return liveReplacer.replace(live, serverContext)
  }
  /** One call of the telefunction, its `Live` sent and revived. */
  function call(): Live<number> {
    state.calls++
    const { metadata } = send(new LiveCell(state.version, [source]))
    const revived = liveReviver.revive(metadata, pageContext)
    revived.onEnd?.(() => state.forgotten++)
    return revived.value as Live<number>
  }
  return { ...state, state, call, send }
}

/** The first channel the server opened. */
function firstChannel(channels: Map<string, MemoryChannel>): MemoryChannel {
  const [channel] = channels.values()
  assert(channel)
  return channel
}

/** Lets a refetch waiting for `REFETCH_WINDOW` start, if one waits. */
function afterRefetchWindow() {
  return sleep(2 * REFETCH_WINDOW)
}

function sleep(ms: number) {
  return new Promise((resolve) => setTimeout(resolve, ms))
}

/** The ms between the call at `index - 1` of `calledAt` and the one at `index`. */
function gap(calledAt: number[], index: number): number {
  return at(calledAt, index) - at(calledAt, index - 1)
}

/** The item at `index`, which the test expects to be there. */
function at<T>(items: readonly T[], index: number): T {
  const item = items.at(index)
  assert(item !== undefined)
  return item
}

/** A delay the code waits, as the test measures it: on a busy machine, Node's timers can fire some ms early by
 *  `performance.now()`. */
function atLeast(ms: number): number {
  return ms - 20
}

describe('a Live in the browser', () => {
  it('calls its telefunction again when it went stale, takes the new channel, and calls onChange()', async () => {
    const { state, call } = app()
    const created = performance.now()
    const live = call()
    const changes: number[] = []
    const calledAt: number[] = []
    state.callAgain = async () => {
      calledAt.push(performance.now())
      return call()
    }
    live.onChange(() => changes.push(live.data))
    state.write()
    await vi.waitFor(() => expect(changes).toEqual([1]))
    // Not before 100 ms after the first call.
    expect(at(calledAt, 0) - created).toBeGreaterThanOrEqual(atLeast(REFETCH_WINDOW))
    expect(state.calls).toBe(2)
    // The first channel closed, and the server stopped watching it.
    expect([...state.channels.values()].map((channel) => channel.isClosed)).toEqual([true, false])
    expect(state.watchers.size).toBe(1)
    state.write()
    await vi.waitFor(() => expect(changes).toEqual([1, 2]))
  })

  it('takes an unbound onChange(), as useSyncExternalStore() calls it, and removes it when its signal aborts', async () => {
    const { state, call } = app()
    const live = call()
    const { onChange } = live
    let changes = 0
    const controller = new AbortController()
    onChange(() => changes++, { signal: controller.signal })
    const unsubscribe = onChange(() => changes++)
    onChange(() => changes++, { signal: AbortSignal.abort() })
    state.write()
    await vi.waitFor(() => expect(changes).toBe(2))
    controller.abort()
    unsubscribe()
    state.write()
    await vi.waitFor(() => expect(live.data).toBe(2))
    expect(changes).toBe(2)
  })

  it('calls the other onChange() callbacks when one throws, and reports its error', async () => {
    const { state, call } = app()
    const live = call()
    const error = new Error('render failed')
    const consoleError = vi.spyOn(console, 'error').mockImplementation(() => {})
    live.onChange(() => {
      throw error
    })
    let changes = 0
    live.onChange(() => changes++)
    state.write()
    await vi.waitFor(() => expect(changes).toBe(1))
    expect(consoleError).toHaveBeenCalledWith(error)
    consoleError.mockRestore()
  })

  it('makes one call at a time, and the writes made while it runs are fetched by one more', async () => {
    const { state, call } = app()
    const live = call()
    live.onChange(() => {})
    let running = 0
    let mostRunning = 0
    const returns: (() => void)[] = []
    state.callAgain = async () => {
      mostRunning = Math.max(mostRunning, ++running)
      const returned = call()
      await new Promise<void>((resolve) => returns.push(resolve))
      running--
      return returned
    }
    state.write()
    await vi.waitFor(() => expect(returns).toHaveLength(1))
    for (let i = 0; i < 19; i++) state.write()
    at(returns, 0)()
    await vi.waitFor(() => expect(returns).toHaveLength(2))
    at(returns, 1)()
    await vi.waitFor(() => expect(live.data).toBe(20))
    await afterRefetchWindow()
    expect(mostRunning).toBe(1)
    expect(state.calls).toBe(3)
  })

  it('calls once more for a Live that went stale before the Live making the call took it over, and only then', async () => {
    const { state, call } = app()
    const live = call()
    live.onChange(() => {})
    state.callAgain = async () => {
      const returned = call()
      // A write that changes the rows of the new read only, as one to a row the first read didn't return.
      if (state.calls === 2) await at([...state.channels.values()], -1).send()
      return returned
    }
    state.write()
    await vi.waitFor(() => expect(state.calls).toBe(3))
    expect(live.data).toBe(1)
    await afterRefetchWindow()
    expect(state.calls).toBe(3)
  })

  it('closes with the error of a call that fails, and calls no more', async () => {
    const { state, call } = app()
    const live = call()
    live.onChange(() => {})
    const closes: (Error | null)[] = []
    live.onClose((err) => void closes.push(err))
    const abort = Abort('no longer allowed')
    state.callAgain = async () => {
      throw abort
    }
    state.write()
    await vi.waitFor(() => expect(live.isClosed).toBe(true))
    expect(await live.closed).toBe(abort)
    expect(closes).toEqual([abort])
    expect(state.watchers.size).toBe(0)
    expect(state.forgotten).toBe(1)
    // Called at once once closed.
    live.onClose((err) => void closes.push(err))
    expect(closes).toEqual([abort, abort])
    state.write()
    await afterRefetchWindow()
    expect(state.signals).toHaveLength(1)
  })

  it('closes with a usage error when a call returns no Live', async () => {
    const { state, call } = app()
    const live = call()
    live.onChange(() => {})
    state.callAgain = async () => 42
    state.write()
    expect(await live.closed).toBeInstanceOf(Error)
    expect(state.watchers.size).toBe(0)
    expect(state.forgotten).toBe(1)
  })

  it("calls again, waiting longer each time, while the server can't be reached, and again at once on reconnect", async () => {
    const { state, call } = app()
    const live = call()
    live.onChange(() => {})
    const calledAt: number[] = []
    const failing = async () => {
      calledAt.push(performance.now())
      throw new NetworkError('No Server Connection', false)
    }
    state.callAgain = failing
    state.write()
    await vi.waitFor(() => expect(calledAt).toHaveLength(3), { timeout: 3_000 })
    expect(gap(calledAt, 1)).toBeGreaterThanOrEqual(atLeast(500))
    expect(gap(calledAt, 2)).toBeGreaterThanOrEqual(atLeast(1_000))
    // The channel's connection is back: the call waiting for 2 s goes once 100 ms passed since the last one.
    state.callAgain = async () => {
      calledAt.push(performance.now())
      return call()
    }
    firstChannel(state.channels).reconnect()
    await vi.waitFor(() => expect(live.data).toBe(1))
    expect(gap(calledAt, 3)).toBeLessThan(2_000)
    expect(live.isClosed).toBe(false)
    // After a call that succeeded, the wait starts at 500 ms again.
    state.callAgain = failing
    state.write()
    await vi.waitFor(() => expect(calledAt).toHaveLength(6), { timeout: 3_000 })
    expect(gap(calledAt, 5)).toBeGreaterThanOrEqual(atLeast(500))
    expect(gap(calledAt, 5)).toBeLessThan(2_000)
  })

  it('a refetch that never gets an answer keeps no later change from the page', async () => {
    const { state, call } = app()
    const live = call()
    live.onChange(() => {})
    const { callAgain } = state
    state.callAgain = () => new Promise(() => {})
    state.write()
    await vi.waitFor(() => expect(state.signals.length).toBe(1))
    state.callAgain = callAgain
    for (const channel of state.channels.values()) {
      channel.disconnect()
      channel.reconnect()
    }
    state.write()
    await vi.waitFor(() => expect(live.data).toBe(2), { timeout: 4000 })
    // The call that got no answer was ended.
    expect(at(state.signals, 0).aborted).toBe(true)
  })

  it('waits 500 ms again after a failure that follows a call made again that succeeded, without a reconnect', async () => {
    const { state, call } = app()
    const live = call()
    live.onChange(() => {})
    const calledAt: number[] = []
    const failing = async () => {
      calledAt.push(performance.now())
      throw new NetworkError('No Server Connection', false)
    }
    state.callAgain = failing
    state.write()
    await vi.waitFor(() => expect(calledAt).toHaveLength(1))
    // The server can be reached again, and no reconnect tells: the call made again after 500 ms succeeds.
    state.callAgain = async () => {
      calledAt.push(performance.now())
      return call()
    }
    await vi.waitFor(() => expect(live.data).toBe(1))
    state.callAgain = failing
    state.write()
    await vi.waitFor(() => expect(calledAt).toHaveLength(4), { timeout: 2_000 })
    expect(gap(calledAt, 3)).toBeGreaterThanOrEqual(atLeast(500))
    // Not doubled: a 1 s wait, early by a ms or so, would pass a bound of 1 s.
    expect(gap(calledAt, 3)).toBeLessThan(atLeast(1_000))
    expect(live.isClosed).toBe(false)
  })

  it("makes the call waiting to be made again, and no other, when writes come while the server can't be reached", async () => {
    vi.useFakeTimers()
    onTestFinished(() => {
      vi.useRealTimers()
    })
    const { state, call } = app()
    const live = call()
    live.onChange(() => {})
    const calledAt: number[] = []
    const failing = Promise.withResolvers<void>()
    state.callAgain = async () => {
      calledAt.push(performance.now())
      if (calledAt.length > 1) return call()
      await failing.promise
      throw new NetworkError('No Server Connection', false)
    }
    state.write()
    await vi.advanceTimersByTimeAsync(REFETCH_WINDOW)
    expect(calledAt).toHaveLength(1)
    // While the first call runs, then while the call waits to be made again: as to other tables the value was derived
    // from.
    state.write()
    const failedAt = performance.now()
    failing.resolve()
    await vi.advanceTimersByTimeAsync(2 * REFETCH_WINDOW)
    state.write()
    await vi.advanceTimersByTimeAsync(500)
    expect(live.data).toBe(3)
    expect(calledAt).toHaveLength(2)
    expect(at(calledAt, 1) - failedAt).toBeGreaterThanOrEqual(atLeast(500))
    await vi.advanceTimersByTimeAsync(2 * REFETCH_WINDOW)
    expect(calledAt).toHaveLength(2)
  })

  it("calls again while the server can't be reached, told by another copy of telefunc", async () => {
    // Loaded from telefunc's source: a second copy of its class, as an app bundling two copies has.
    const { NetworkError } = await import('../../../telefunc/shared/NetworkError.js')
    const { state, call } = app()
    const live = call()
    live.onChange(() => {})
    state.callAgain = async () => {
      throw new NetworkError('No connection', false)
    }
    state.write()
    await vi.waitFor(() => expect(state.signals).toHaveLength(2))
    expect(live.isClosed).toBe(false)
  })

  it('stops calling again once closed, while it waits to', async () => {
    const { state, call } = app()
    const live = call()
    live.onChange(() => {})
    state.callAgain = async () => {
      throw new NetworkError('No Server Connection', false)
    }
    state.write()
    await vi.waitFor(() => expect(state.signals).toHaveLength(1))
    expect(await live.close()).toBe(null)
    // Past the 500 ms the call waited.
    await sleep(700)
    expect(state.signals).toHaveLength(1)
  })

  it('aborts the running call when closed, and closes once', async () => {
    const { state, call } = app()
    const live = call()
    live.onChange(() => {})
    let closes = 0
    live.onClose(async (err) => {
      expect(err).toBe(null)
      closes++
    })
    state.callAgain = ({ signal }) =>
      new Promise((_, reject) => signal.addEventListener('abort', () => reject(Abort())))
    state.write()
    await vi.waitFor(() => expect(state.signals).toHaveLength(1))
    const closed = live.close()
    expect(live.isClosed).toBe(true)
    expect(live.close()).toBe(closed)
    expect(await closed).toBe(null)
    expect(state.signals.map((signal) => signal.aborted)).toEqual([true])
    expect(closes).toBe(1)
    expect(state.watchers.size).toBe(0)
  })

  it('calls again when it loses its channel, and closes when it aborts it', async () => {
    const { state, call } = app()
    const live = call()
    live.onChange(() => {})
    firstChannel(state.channels).end()
    await vi.waitFor(() => expect(state.calls).toBe(2))
    expect(live.isClosed).toBe(false)
    const abort = Abort('gone')
    const last = [...state.channels.values()].at(-1)
    assert(last)
    last.end(abort)
    expect(await live.closed).toBe(abort)
  })

  it('tells when its connection drops, is back, and when it closes, onChange() first, and fetches for none', async () => {
    const { state, call } = app()
    const live = call()
    const told: string[] = []
    const tell = (name: string) => () => {
      told.push(`${name} ${live.isConnected} ${live.isClosed}`)
    }
    live.onClose(tell('close'))
    live.onDisconnect(tell('disconnect'))
    live.onReconnect(tell('reconnect'))
    live.onChange(tell('change'))
    expect(live.isConnected).toBe(true)
    const channel = firstChannel(state.channels)
    channel.disconnect()
    channel.reconnect()
    const connection = ['change false false', 'disconnect false false', 'change true false', 'reconnect true false']
    expect(told).toEqual(connection)
    await afterRefetchWindow()
    expect(state.calls).toBe(1)
    // The channel a refetch takes over is no reconnect.
    state.write()
    await vi.waitFor(() => expect(live.data).toBe(1))
    await live.close()
    expect(told).toEqual([...connection, 'change true false', 'change false true', 'close false true'])
  })
})

describe('a Live in the browser, given onChange() or onStale()', () => {
  it('calls its telefunction again only once it has an onChange() callback, for a write made before too', async () => {
    const { state, call } = app()
    const live = call()
    state.write()
    await afterRefetchWindow()
    expect(state.calls).toBe(1)
    const changes: number[] = []
    live.onChange(() => changes.push(live.data))
    await vi.waitFor(() => expect(changes).toEqual([1]))
    expect(state.calls).toBe(2)
  })

  it('neither calls its telefunction again nor takes a callback kind for a callback whose signal aborted already', async () => {
    const { state, call } = app()
    const changing = call()
    changing.onChange(() => {}, { signal: AbortSignal.abort() })
    state.write()
    await afterRefetchWindow()
    expect(state.calls).toBe(1)
    let stale = 0
    changing.onStale(() => stale++)
    await vi.waitFor(() => expect(stale).toBe(1))
    expect(() => changing.onChange(() => {})).toThrow()
    const staling = call()
    staling.onStale(() => {}, { signal: AbortSignal.abort() })
    const changes: number[] = []
    staling.onChange(() => changes.push(staling.data))
    expect(() => staling.onStale(() => {})).toThrow()
    state.write()
    await vi.waitFor(() => expect(changes).toEqual([2]))
  })

  it('calls an onStale() callback once it went stale or lost its channel, and calls its telefunction no more', async () => {
    for (const goStale of [(channel: MemoryChannel) => channel.send(), (channel: MemoryChannel) => channel.end()]) {
      const { state, call } = app()
      const live = call()
      // Unbound, as a library takes it.
      const { onStale } = live
      const stale = { kept: 0, removed: 0, aborted: 0, cancelled: 0 }
      // A callback cancelling another, as a view closing in it does.
      const cancelling = new AbortController()
      onStale(() => {
        stale.kept++
        cancelling.abort()
      })
      const remove = onStale(() => stale.removed++)
      const controller = new AbortController()
      onStale(() => stale.aborted++, { signal: controller.signal })
      onStale(() => stale.cancelled++, { signal: cancelling.signal })
      remove()
      controller.abort()
      const channel = firstChannel(state.channels)
      await goStale(channel)
      await channel.send()
      channel.end()
      await afterRefetchWindow()
      expect(stale).toEqual({ kept: 1, removed: 0, aborted: 0, cancelled: 0 })
      expect(state.signals).toHaveLength(0)
      expect(live.isClosed).toBe(false)
    }
  })

  it('calls an onStale() callback given after it went stale, once, unless removed before', async () => {
    const { state, call } = app()
    const live = call()
    state.write()
    let stale = 0
    live.onStale(() => stale++)
    const remove = live.onStale(() => stale++)
    const controller = new AbortController()
    live.onStale(() => stale++, { signal: controller.signal })
    remove()
    controller.abort()
    expect(stale).toBe(0)
    await vi.waitFor(() => expect(stale).toBe(1))
    await firstChannel(state.channels).send()
    await afterRefetchWindow()
    expect(stale).toBe(1)
    expect(state.signals).toHaveLength(0)
  })

  it('reports each onStale() and onChange() callback that throws or rejects, and calls the others', async () => {
    const consoleError = vi.spyOn(console, 'error').mockImplementation(() => {})
    const { state, call } = app()
    const thrown = new Error('render failed')
    const rejected = new Error('save failed')
    const called: string[] = []
    /** Registers a callback that throws, one that rejects, and one that records `name`. */
    const register = (on: (callback: () => unknown) => unknown, name: string) => {
      on(() => {
        throw thrown
      })
      on(async () => {
        throw rejected
      })
      on(() => called.push(name))
    }
    const [early, changing, late] = [call(), call(), call()]
    register(early.onStale, 'stale before')
    register(changing.onChange, 'change')
    state.write()
    register(late.onStale, 'stale after')
    await vi.waitFor(() => expect(called.sort()).toEqual(['change', 'stale after', 'stale before']))
    await vi.waitFor(() => expect(consoleError).toHaveBeenCalledTimes(6))
    const reported = consoleError.mock.calls.map(([err]) => err)
    expect(reported.filter((err) => err === thrown)).toHaveLength(3)
    expect(reported.filter((err) => err === rejected)).toHaveLength(3)
    consoleError.mockRestore()
  })

  it('closes with the Abort of the server aborting its channel, without calling onStale()', async () => {
    const { state, call } = app()
    const live = call()
    let stale = 0
    live.onStale(() => stale++)
    const closes: (Error | null)[] = []
    live.onClose((err) => void closes.push(err))
    const abort = Abort('gone')
    firstChannel(state.channels).end(abort)
    expect(await live.closed).toBe(abort)
    expect(closes).toEqual([abort])
    expect(stale).toBe(0)
  })
})

describe('a Live watch() gives TanStack Query', () => {
  it('is fetched again by TanStack Query alone, once per write', async () => {
    vi.stubGlobal('window', globalThis)
    const { state, call } = app()
    const client = new QueryClient()
    const queryFn = watch(async () => call())
    const observer = new QueryObserver(client, { queryKey: ['version'], queryFn, staleTime: Infinity })
    const stop = observer.subscribe(() => {})
    await vi.waitFor(() => expect(observer.getCurrentResult().data).toBe(0))
    state.write()
    await vi.waitFor(() => expect(observer.getCurrentResult().data).toBe(1))
    await afterRefetchWindow()
    // Its `Live`s called the telefunction again none of the times.
    expect([state.calls, state.signals.length]).toEqual([2, 0])
    expect([...state.channels.values()].map((channel) => channel.isClosed)).toEqual([true, false])
    stop()
    client.clear()
    vi.unstubAllGlobals()
  })

  it('is fetched by a second call, in the same fetch, when its channel reconnects before the first is answered', async () => {
    vi.stubGlobal('window', globalThis)
    const { state, call } = app()
    let isAnswered = true
    const telefunction = async () => {
      if (!isAnswered) await new Promise(() => {})
      return call()
    }
    const client = new QueryClient()
    const queryFn = watch(telefunction)
    const observer = new QueryObserver(client, { queryKey: ['version'], queryFn, staleTime: Infinity })
    const stop = observer.subscribe(() => {})
    await vi.waitFor(() => expect(observer.getCurrentResult().data).toBe(0))
    isAnswered = false
    state.write()
    await vi.waitFor(() => expect(observer.getCurrentResult().isFetching).toBe(true))
    isAnswered = true
    firstChannel(state.channels).disconnect()
    firstChannel(state.channels).reconnect()
    await vi.waitFor(() => expect(observer.getCurrentResult().data).toBe(1))
    expect(state.calls).toBe(2)
    stop()
    client.clear()
    vi.unstubAllGlobals()
  })
})

describe('a Live read while the broker opens each listener later', () => {
  const folder = mkdtempSync(join(tmpdir(), 'live-deno-'))
  afterAll(() => rmSync(folder, { recursive: true, force: true }))
  const t = sqliteTable('t', { id: integer('id').primaryKey(), v: integer('v') })

  /** A telefunction reading row 1 of `t` live after an `await`, as on Deno, where telefunc's context is gone then, or
   *  on Node, in a call's context; `returning` runs once the read's SQL ran, as an ORM still making its result; the
   *  `Live` is sent `sendAfter` ms after the read. Also the page calling it, and the broker's listeners. */
  function app(
    name: string,
    {
      sendAfter = 0,
      runtime = 'deno',
      returning = async () => {},
    }: { sendAfter?: number; runtime?: 'deno' | 'node'; returning?: (path: string) => Promise<void> } = {},
  ) {
    const path = join(folder, `${name}.sqlite`)
    const sqlite = new Database(path)
    sqlite.exec('create table t (id integer primary key, v integer); insert into t values (1, 1), (2, 2)')
    const broker = { listens: 0, unsubscribes: 0 }
    let seq = 0
    const transport: BroadcastTransport = {
      listen: () => {
        broker.listens++
        return {
          opened: new Promise<void>((resolve) => setTimeout(resolve, 12)),
          unsubscribe: () => void broker.unsubscribes++,
        }
      },
      listenBinary: () => () => {},
      send: () => ({ seq: ++seq, timestamp: 0 }),
      sendBinary: () => ({ seq: ++seq, timestamp: 0 }),
    }
    const db = liveDrizzle(drizzle({ client: sqlite }), { transport })
    const channels = new Map<string, MemoryChannel>()
    const serverContext = {
      createChannel() {
        const channel = new MemoryChannel()
        channels.set(channel.id, channel)
        return channel
      },
      isRoot: true,
    } as unknown as ServerReplacerContext
    const pageContext = {
      createChannel: ({ channelId }: { channelId: string }) => channels.get(channelId),
      callAgain: () => call(),
    } as unknown as ClientReviverContext
    const state = { calls: 0 }
    const read = () =>
      readLive(async () => {
        const rows = await db.select().from(t).where(eq(t.id, 1))
        await returning(path)
        return rows
      }, 'liveDrizzle()')
    async function call(): Promise<Live<unknown[]>> {
      state.calls++
      let rows: unknown
      if (runtime === 'node') rows = await inRequest(read)
      else {
        const global = globalThis as { Deno?: unknown }
        global.Deno = {}
        try {
          await Promise.resolve()
          rows = await read()
        } finally {
          delete global.Deno
        }
      }
      if (sendAfter > 0) await new Promise((resolve) => setTimeout(resolve, sendAfter))
      const { metadata } = liveReplacer.replace(rows, serverContext)
      return liveReviver.revive(metadata, pageContext).value as Live<unknown[]>
    }
    return { state, broker, db, path, call }
  }

  /** The rows of each `onChange()` of `live`. */
  function changesOf(live: Live<unknown[]>): unknown[] {
    const changes: unknown[] = []
    live.onChange(() => changes.push(live.data))
    return changes
  }

  for (const [when, sendAfter] of [
    ['after', 0],
    ['before', 30],
  ] as const) {
    it(`fetches once more once its listener opened ${when} it was sent, then listens until the client lets go`, async () => {
      const { state, broker, call } = app(`opened-${when}-sent`, { sendAfter })
      const live = await call()
      const changes = changesOf(live)
      await vi.waitFor(() => expect(changes).toEqual([[{ id: 1, v: 1 }]]))
      await afterRefetchWindow()
      expect([state.calls, broker.listens, broker.unsubscribes]).toEqual([2, 2, 0])
      expect(changes).toHaveLength(1)
      await live.close()
      expect([state.calls, broker.listens, broker.unsubscribes]).toEqual([2, 2, 1])
    })
  }

  it('fetches the change another server made before its listener opened, then one made later, and nothing more', async () => {
    const { state, broker, db, path, call } = app('changed-meanwhile')
    const live = await call()
    const changes = changesOf(live)
    // Another server's write, after the read and before this server's listener to `t` opened.
    expect(broker.listens).toBe(2)
    const other = new Database(path)
    other.prepare('update t set v = 5 where id = 1').run()
    other.close()
    await vi.waitFor(() => expect(changes).toEqual([[{ id: 1, v: 5 }]]))
    db.update(t).set({ v: 7 }).where(eq(t.id, 1)).run()
    await vi.waitFor(() => expect(changes).toEqual([[{ id: 1, v: 5 }], [{ id: 1, v: 7 }]]))
    expect([state.calls, broker.listens, broker.unsubscribes]).toEqual([3, 2, 0])
    await afterRefetchWindow()
    expect(changes).toHaveLength(2)
    expect([state.calls, broker.listens, broker.unsubscribes]).toEqual([3, 2, 0])
    await live.close()
    expect([state.calls, broker.listens, broker.unsubscribes]).toEqual([3, 2, 1])
  })

  /** After the read's SQL: another server writes row 1, then this one's listener opens, then the result returns. */
  async function missedMeanwhile(path: string): Promise<void> {
    const other = new Database(path)
    other.prepare('update t set v = 5 where id = 1').run()
    other.close()
    await new Promise((resolve) => setTimeout(resolve, 20))
  }

  it('fetches once more, on Deno, the change another server made while its listener opened, before the result returned', async () => {
    const { state, broker, call } = app('opened-while-returning-deno', { returning: missedMeanwhile })
    const live = await call()
    const changes = changesOf(live)
    expect(live.data).toEqual([{ id: 1, v: 1 }])
    await vi.waitFor(() => expect(changes).toEqual([[{ id: 1, v: 5 }]]))
    await afterRefetchWindow()
    expect(changes).toHaveLength(1)
    expect([state.calls, broker.listens, broker.unsubscribes]).toEqual([2, 2, 0])
    await live.close()
    expect([state.calls, broker.listens, broker.unsubscribes]).toEqual([2, 2, 1])
  })

  it('runs the query again, on Node, once another server made a change while its listener opened', async () => {
    const { state, broker, call } = app('opened-while-returning-node', { runtime: 'node', returning: missedMeanwhile })
    const live = await call()
    expect(live.data).toEqual([{ id: 1, v: 5 }])
    await afterRefetchWindow()
    expect([state.calls, broker.listens, broker.unsubscribes]).toEqual([1, 2, 0])
    await live.close()
    expect(broker.unsubscribes).toBe(1)
  })
})

describe('the server', () => {
  it('sends a Live the telefunction returned, and refuses one inside another value before opening a channel', () => {
    const { context, createChannel } = refusingContext(false)
    expect(() => liveReplacer.replace(new LiveCell(1), context)).toThrow()
    expect(createChannel).not.toHaveBeenCalled()
    const { send } = app()
    expect(send(new LiveCell(1)).metadata).toMatchObject({ data: 1 })
    expect(send(derived(() => 2)).metadata).toMatchObject({ data: 2 })
  })

  it('refuses a Live read outside a telefunction call, and one derived from it, before opening a channel', async () => {
    const { context, createChannel } = refusingContext(true)
    const rows = await readLive(async () => [1, 2], 'a test')
    expect(() => liveReplacer.replace(rows, context)).toThrow()
    const count = derived(() => rows.data.length)
    expect(() => liveReplacer.replace(count, context)).toThrow()
    expect(createChannel).not.toHaveBeenCalled()
  })
})

describe('the onStale() callbacks of a Live on the server', () => {
  it('commits a write and tells the client when one throws or rejects', async () => {
    const consoleError = vi.spyOn(console, 'error').mockImplementation(() => {})
    const folder = mkdtempSync(join(tmpdir(), 'live-on-stale-'))
    const sqlite = new Database(join(folder, 'app.sqlite'))
    try {
      sqlite.exec('create table t (id integer primary key, v integer); insert into t values (1, 1)')
      const t = sqliteTable('t', { id: integer('id').primaryKey(), v: integer('v') })
      const db = liveDrizzle(drizzle({ client: sqlite }))
      const thrown = new Error('render failed')
      const rejected = new Error('save failed')
      const cancelling = new AbortController()
      let cancelled = 0
      const live = await inRequest(async () => {
        const rows = await db.select().from(t).where(eq(t.id, 1)).live()
        rows.onStale(() => {
          void rows.close()
          cancelling.abort()
        })
        rows.onStale(() => cancelled++, { signal: cancelling.signal })
        rows.onStale(() => {
          throw thrown
        })
        rows.onStale(async () => {
          throw rejected
        })
        return rows
      })
      const { state, send } = app()
      send(live)
      let signals = 0
      firstChannel(state.channels).listen(() => signals++)
      db.update(t).set({ v: 2 }).where(eq(t.id, 1)).run()
      expect(sqlite.prepare('select v from t where id = 1').get()).toEqual({ v: 2 })
      expect(live.isClosed).toBe(true)
      expect(signals).toBe(1)
      expect(cancelled).toBe(0)
      await vi.waitFor(() => expect(consoleError.mock.calls).toEqual([[thrown], [rejected]]))
    } finally {
      sqlite.close()
      rmSync(folder, { recursive: true, force: true })
      consoleError.mockRestore()
    }
  })

  it('tells the client it went stale after the server closed it', () => {
    const watchers = new Set<() => void>()
    const source: LiveSource = {
      subscribe(onStale) {
        watchers.add(onStale)
        return () => watchers.delete(onStale)
      },
      release() {},
    }
    const { state, send } = app()
    const live = new LiveCell(1, [source])
    send(live)
    void live.close()
    let signals = 0
    firstChannel(state.channels).listen(() => signals++)
    for (const onStale of [...watchers]) onStale()
    expect(signals).toBe(1)
  })
})
