// Both halves of the wire as telefunc runs them: the server's replacer sends a `LiveCell`, and the page's reviver
// revives it, over a channel in memory. Each `recall()` is a new call of the telefunction.

import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { config as serverConfig } from 'telefunc'
import type { ReplacerType, ServerReplacerContext } from 'telefunc'
import { Abort, ConnectionError, config as clientConfig } from 'telefunc/client'
import type { ClientReviverContext, ReviverType } from 'telefunc/client'
import { derived, type Live, LiveCell, type LiveSource } from '../live/live.js'
import { readLive } from '../engine/liveQuery.js'
import { EXTENSION_NAME } from './shared.js'

// The page's config: in Node, `telefunc/client` has none.
vi.mock('telefunc/client', async (importOriginal) => ({
  ...(await importOriginal<object>()),
  config: { extensions: [] },
}))
await import('./server.js')
await import('./client.js')
const liveReplacer = extensionOf(serverConfig.extensions).responseTypes![0] as ReplacerType<
  never,
  ServerReplacerContext
>
const liveReviver = extensionOf(
  (clientConfig as unknown as { extensions: { name: string; responseTypes?: unknown[] }[] }).extensions,
).responseTypes![0] as ReviverType<never, ClientReviverContext>

function extensionOf<E extends { name: string; responseTypes?: unknown[] }>(extensions: E[]): E {
  return extensions.find((extension) => extension.name === EXTENSION_NAME)!
}

/** A channel in memory: what the server sends reaches the page's listeners, and both ends see it close. */
class MemoryChannel {
  readonly id = crypto.randomUUID()
  private readonly listeners = new Set<() => void>()
  private readonly closeCallbacks = new Set<(err?: Error) => void>()
  private readonly reconnectCallbacks = new Set<() => void>()
  isClosed = false
  send = async () => {
    for (const listener of [...this.listeners]) listener()
  }
  listen = (listener: () => void, opts?: { signal?: AbortSignal }) => add(this.listeners, listener, opts?.signal)
  onClose = (callback: (err?: Error) => void, opts?: { signal?: AbortSignal }) =>
    add(this.closeCallbacks, callback, opts?.signal)
  onReconnect = (callback: () => void, opts?: { signal?: AbortSignal }) =>
    void add(this.reconnectCallbacks, callback, opts?.signal)
  close = async () => this.end()
  abort = (abortValue: unknown) => this.end(Abort(abortValue))
  reconnect() {
    for (const callback of [...this.reconnectCallbacks]) callback()
  }
  end(err?: Error) {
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
    /** The page's `recall()`: by default, a new call. */
    recall: (_opts: { signal?: AbortSignal }): Promise<unknown> => Promise.resolve(call()),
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
    recall: (opts: { signal?: AbortSignal } = {}) => {
      state.signals.push(opts.signal!)
      return state.recall(opts)
    },
  } as unknown as ClientReviverContext
  /** One call of the telefunction, its `Live` sent and revived. */
  function call(): Live<number> {
    state.calls++
    const { metadata } = liveReplacer.replace(new LiveCell(state.version, [source]) as never, serverContext)
    const revived = liveReviver.revive(metadata, pageContext)
    revived.onEnd?.(() => state.forgotten++)
    return revived.value as Live<number>
  }
  return { ...state, state, call }
}

beforeEach(() => {
  vi.useFakeTimers()
})
afterEach(() => {
  vi.useRealTimers()
})

describe('a Live in the browser', () => {
  it('calls its telefunction again when it went stale, takes the new channel, and calls onChange()', async () => {
    const { state, call } = app()
    const live = call()
    const changes: number[] = []
    live.onChange(() => changes.push(live.data))
    state.write()
    // Not before 100 ms after the first call.
    await vi.advanceTimersByTimeAsync(25)
    expect(state.calls).toBe(1)
    await vi.advanceTimersByTimeAsync(80)
    expect(changes).toEqual([1])
    expect(state.calls).toBe(2)
    // The first channel closed, and the server stopped watching it.
    expect([...state.channels.values()].map((channel) => channel.isClosed)).toEqual([true, false])
    expect(state.watchers.size).toBe(1)
    state.write()
    await vi.advanceTimersByTimeAsync(100)
    expect(changes).toEqual([1, 2])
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
    await vi.advanceTimersByTimeAsync(100)
    expect(changes).toBe(2)
    controller.abort()
    unsubscribe()
    state.write()
    await vi.advanceTimersByTimeAsync(100)
    expect(live.data).toBe(2)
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
    await vi.advanceTimersByTimeAsync(100)
    expect(changes).toBe(1)
    expect(consoleError).toHaveBeenCalledWith(error)
    consoleError.mockRestore()
  })

  it('makes one call at a time, and the last write is fetched', async () => {
    const { state, call } = app()
    const live = call()
    let running = 0
    let mostRunning = 0
    state.recall = async () => {
      mostRunning = Math.max(mostRunning, ++running)
      await new Promise((resolve) => setTimeout(resolve, 30))
      running--
      return call()
    }
    for (let i = 0; i < 20; i++) {
      state.write()
      await vi.advanceTimersByTimeAsync(10)
    }
    await vi.advanceTimersByTimeAsync(1_000)
    expect(mostRunning).toBe(1)
    expect(live.data).toBe(20)
    // A call at most every 100 ms over the 200 ms of writes.
    expect(state.calls).toBeLessThanOrEqual(4)
  })

  it('calls once more for a Live that went stale before the Live making the call took it over, and only then', async () => {
    const { state, call } = app()
    const live = call()
    state.recall = async () => {
      const returned = call()
      // A write that changes the rows of the new read only, as one to a row the first read didn't return.
      await [...state.channels.values()].at(-1)!.send()
      return returned
    }
    state.write()
    await vi.advanceTimersByTimeAsync(100)
    expect(state.calls).toBe(2)
    expect(live.data).toBe(1)
    state.recall = async () => call()
    await vi.advanceTimersByTimeAsync(100)
    expect(state.calls).toBe(3)
    await vi.advanceTimersByTimeAsync(1_000)
    expect(state.calls).toBe(3)
  })

  it('closes with the error of a call that fails, and calls no more', async () => {
    const { state, call } = app()
    const live = call()
    const closes: (Error | null)[] = []
    live.onClose((err) => void closes.push(err))
    const abort = Abort('no longer allowed')
    state.recall = async () => {
      throw abort
    }
    state.write()
    await vi.advanceTimersByTimeAsync(100)
    expect(live.isClosed).toBe(true)
    expect(await live.closed).toBe(abort)
    expect(closes).toEqual([abort])
    expect(state.watchers.size).toBe(0)
    expect(state.forgotten).toBe(1)
    // Called at once once closed.
    live.onClose((err) => void closes.push(err))
    expect(closes).toEqual([abort, abort])
    state.write()
    await vi.advanceTimersByTimeAsync(1_000)
    expect(state.signals).toHaveLength(1)
  })

  it('closes with a usage error when a call returns no Live', async () => {
    const { state, call } = app()
    const live = call()
    state.recall = async () => 42
    state.write()
    await vi.advanceTimersByTimeAsync(100)
    expect((await live.closed)?.message).toContain('[Wrong Usage]')
  })

  it("calls again, waiting longer each time, while the server can't be reached, and again at once on reconnect", async () => {
    const { state, call } = app()
    const live = call()
    const failing = async () => {
      throw new ConnectionError()
    }
    state.recall = failing
    state.write()
    await vi.advanceTimersByTimeAsync(100)
    expect(state.signals).toHaveLength(1)
    await vi.advanceTimersByTimeAsync(500)
    expect(state.signals).toHaveLength(2)
    await vi.advanceTimersByTimeAsync(999)
    expect(state.signals).toHaveLength(2)
    await vi.advanceTimersByTimeAsync(1)
    expect(state.signals).toHaveLength(3)
    // The channel's connection is back: the call waiting for 2 s goes once 100 ms passed since the last one.
    state.recall = async () => call()
    state.channels.values().next().value!.reconnect()
    await vi.advanceTimersByTimeAsync(100)
    expect(state.signals).toHaveLength(4)
    expect(live.data).toBe(1)
    expect(live.isClosed).toBe(false)
    // After a call that succeeded, the wait starts at 500 ms again.
    state.recall = failing
    state.write()
    await vi.advanceTimersByTimeAsync(100)
    expect(state.signals).toHaveLength(5)
    await vi.advanceTimersByTimeAsync(500)
    expect(state.signals).toHaveLength(6)
  })

  it('waits 500 ms again after a failure that follows a call made again that succeeded, without a reconnect', async () => {
    const { state, call } = app()
    const live = call()
    const failing = async () => {
      throw new ConnectionError()
    }
    state.recall = failing
    state.write()
    await vi.advanceTimersByTimeAsync(100)
    expect(state.signals).toHaveLength(1)
    // The server can be reached again, and no reconnect tells: the call made again after 500 ms succeeds.
    state.recall = async () => call()
    await vi.advanceTimersByTimeAsync(500)
    expect(state.signals).toHaveLength(2)
    expect(live.data).toBe(1)
    state.recall = failing
    state.write()
    await vi.advanceTimersByTimeAsync(100)
    expect(state.signals).toHaveLength(3)
    await vi.advanceTimersByTimeAsync(499)
    expect(state.signals).toHaveLength(3)
    await vi.advanceTimersByTimeAsync(1)
    expect(state.signals).toHaveLength(4)
    expect(live.isClosed).toBe(false)
  })

  it("makes the call waiting to be made again, and no other, when writes come while the server can't be reached", async () => {
    const { state, call } = app()
    const live = call()
    const start = Date.now()
    const calledAt: number[] = []
    // The server can't be reached for 300 ms, and a call takes 150 ms.
    state.recall = async () => {
      const at = Date.now() - start
      calledAt.push(at)
      await new Promise((resolve) => setTimeout(resolve, 150))
      if (at < 300) throw new ConnectionError()
      return call()
    }
    state.write()
    // While the first call runs, then while the call waits to be made again: as to other tables the value was derived
    // from.
    await vi.advanceTimersByTimeAsync(200)
    state.write()
    await vi.advanceTimersByTimeAsync(200)
    state.write()
    await vi.advanceTimersByTimeAsync(2_000)
    expect(calledAt).toEqual([100, 750])
    expect(live.data).toBe(3)
    expect(vi.getTimerCount()).toBe(0)
  })

  it("calls again while the server can't be reached, told by another copy of telefunc", async () => {
    // Loaded from telefunc's source: a second copy of its class, as an app bundling two copies has.
    const { NetworkError } = await import('../../../telefunc/shared/NetworkError.js')
    const { state, call } = app()
    const live = call()
    state.recall = async () => {
      throw new NetworkError('No connection', false)
    }
    state.write()
    await vi.advanceTimersByTimeAsync(600)
    expect(state.signals).toHaveLength(2)
    expect(live.isClosed).toBe(false)
  })

  it('stops calling again once closed, while it waits to', async () => {
    const { state, call } = app()
    const live = call()
    state.recall = async () => {
      throw new ConnectionError()
    }
    state.write()
    await vi.advanceTimersByTimeAsync(100)
    expect(state.signals).toHaveLength(1)
    expect(await live.close()).toBe(null)
    expect(vi.getTimerCount()).toBe(0)
    await vi.advanceTimersByTimeAsync(20_000)
    expect(state.signals).toHaveLength(1)
  })

  it('aborts the running call when closed, and closes once', async () => {
    const { state, call } = app()
    const live = call()
    let closes = 0
    live.onClose(async (err) => {
      expect(err).toBe(null)
      closes++
    })
    state.recall = ({ signal }) => new Promise((_, reject) => signal!.addEventListener('abort', () => reject(Abort())))
    state.write()
    await vi.advanceTimersByTimeAsync(100)
    const closed = live.close()
    expect(live.isClosed).toBe(true)
    expect(live.close()).toBe(closed)
    expect(await closed).toBe(null)
    expect(state.signals[0]!.aborted).toBe(true)
    expect(closes).toBe(1)
    expect(state.watchers.size).toBe(0)
  })

  it('calls again when the server closes its channel, and closes when it aborts it', async () => {
    const { state, call } = app()
    const live = call()
    state.channels.values().next().value!.end()
    await vi.advanceTimersByTimeAsync(100)
    expect(state.calls).toBe(2)
    expect(live.isClosed).toBe(false)
    const abort = Abort('gone')
    ;[...state.channels.values()].at(-1)!.end(abort)
    expect(await live.closed).toBe(abort)
  })
})

describe('the server', () => {
  it('sends a Live the telefunction returned, and refuses one inside another value, naming derived()', () => {
    const context = (isRoot: boolean) =>
      ({ createChannel: () => new MemoryChannel(), isRoot }) as unknown as ServerReplacerContext
    expect(liveReplacer.replace(new LiveCell(1) as never, context(true)).metadata).toMatchObject({ data: 1 })
    expect(() => liveReplacer.replace(new LiveCell(1) as never, context(false))).toThrow(/Wrong Usage.*derived\(\)/)
    expect(liveReplacer.replace(derived(() => 2) as never, context(true)).metadata).toMatchObject({ data: 2 })
  })

  it('refuses a Live read outside a telefunction call, and one derived from it, before opening a channel', async () => {
    const createChannel = vi.fn(() => new MemoryChannel())
    const context = { createChannel, isRoot: true } as unknown as ServerReplacerContext
    const rows = await readLive(async () => [1, 2], 'a test')
    expect(() => liveReplacer.replace(rows as never, context)).toThrow(/Wrong Usage.*outside a telefunction call/)
    const count = derived(() => rows.data.length)
    expect(() => liveReplacer.replace(count as never, context)).toThrow(/Wrong Usage.*outside a telefunction call/)
    expect(createChannel).not.toHaveBeenCalled()
  })
})
