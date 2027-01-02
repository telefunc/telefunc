// A real QueryClient runs the adapter; the telefunction is a stand-in returning a `Live` that goes stale as one in the
// browser does once the server says so.

import assert from 'node:assert'
import {
  InfiniteQueryObserver,
  MutationObserver,
  onlineManager,
  type Query,
  QueryClient,
  type QueryFunction,
  type QueryFunctionContext,
  QueryObserver,
  skipToken,
} from '@tanstack/query-core'
import { Abort, NetworkError } from 'telefunc/client'
import { afterEach, beforeEach, describe, expect, it, onTestFinished, vi } from 'vitest'
import type { Live, LiveCloseCallback } from '../../live/live.js'
import { REFETCH_WINDOW } from '../../live/refetcher.js'
import { watch } from './watch.js'

class StandInLive<T = number> implements Live<T> {
  readonly data: T
  private readonly closing = Promise.withResolvers<Error | null>()
  readonly closed = this.closing.promise
  readonly staleCallbacks = new Set<() => void>()
  readonly closeCallbacks = new Set<LiveCloseCallback>()
  private ended: { err: Error | null } | undefined
  private isStale = false
  constructor(data: T) {
    this.data = data
  }
  get isConnected() {
    return !this.isClosed
  }
  get isClosed() {
    return this.ended !== undefined
  }
  /** `watch()` fetches it again itself. */
  onChange = (): (() => void) => {
    throw new Error('watch() calls onStale(), not onChange()')
  }
  onDisconnect = () => () => {}
  onReconnect = () => () => {}
  onStale = (callback: () => void, opts?: { signal?: AbortSignal }) => {
    if (!this.isStale) return add(this.staleCallbacks, callback, opts)
    queueMicrotask(() => {
      if (!opts?.signal?.aborted && !this.isClosed) callback()
    })
    return () => {}
  }
  onClose = (callback: LiveCloseCallback, opts?: { signal?: AbortSignal }) => {
    if (!this.ended) return add(this.closeCallbacks, callback, opts)
    void callback(this.ended.err)
    return () => {}
  }
  close = () => this.end(null)
  /** The server said it went stale: its `onStale()` callbacks are called once, those given later too. */
  goStale() {
    if (this.isStale) return
    this.isStale = true
    const callbacks = [...this.staleCallbacks]
    this.staleCallbacks.clear()
    for (const callback of callbacks) callback()
  }
  end(err: Error | null) {
    if (!this.ended) {
      this.ended = { err }
      for (const callback of [...this.closeCallbacks]) void callback(err)
      this.closing.resolve(err)
    }
    return this.closed
  }
}

function add<F>(set: Set<F>, callback: F, opts?: { signal?: AbortSignal }): () => void {
  set.add(callback)
  const remove = () => set.delete(callback)
  opts?.signal?.addEventListener('abort', remove)
  return remove
}

/** A telefunction whose n-th call returns a `Live` of `n`, and the times the calls started. Once `hold()` is called,
 *  each call waits for the test to let it return with `returns[n - 1]()`. */
function telefunction() {
  const values: StandInLive[] = []
  const startedAt: number[] = []
  const returns: (() => void)[] = []
  let holding = false
  const call = async (): Promise<Live<number>> => {
    startedAt.push(performance.now())
    const value = new StandInLive(values.length + 1)
    values.push(value)
    if (holding) await new Promise<void>((resolve) => (returns[values.length - 1] = resolve))
    return value
  }
  return { call, values, startedAt, returns, hold: () => (holding = true) }
}

/** A persister that saves each fetch's data once the test settles `saves[n]`. */
function persisted() {
  const saves: PromiseWithResolvers<void>[] = []
  const persister = async <T, C>(queryFn: (context: C) => T | Promise<T>, context: C) => {
    const data = await queryFn(context)
    const save = Promise.withResolvers<void>()
    saves.push(save)
    await save.promise
    return data
  }
  return { saves, persister }
}

/** The data and errors `observer` showed. */
function shown(observer: { subscribe(listener: (result: { data: unknown; error: unknown }) => void): () => void }) {
  const results: unknown[] = []
  const stop = observer.subscribe((result) => results.push(result.error ?? result.data))
  return { results, stop }
}

/** The item at `index`, which the test expects to be there. */
function at<T>(items: readonly T[], index: number): T {
  const item = items[index]
  assert(item !== undefined)
  return item
}

/** Lets a late write of the query land. */
function nextTask() {
  return new Promise((resolve) => setTimeout(resolve, 0))
}

/** Lets a refetch waiting for `REFETCH_WINDOW` start, if one waits. */
function afterRefetchWindow() {
  return new Promise((resolve) => setTimeout(resolve, 2 * REFETCH_WINDOW))
}

let client: QueryClient
beforeEach(() => {
  // In the browser.
  vi.stubGlobal('window', globalThis)
})
afterEach(() => {
  client.clear()
  vi.unstubAllGlobals()
})

describe('watch()', () => {
  it('fetches the query again once its Live went stale, keeping that Live open until the refetch is stored', async () => {
    client = new QueryClient()
    const { call, values, returns, hold } = telefunction()
    const observer = new QueryObserver(client, { queryKey: ['todos'], queryFn: watch(call), staleTime: Infinity })
    const stop = observer.subscribe(() => {})
    await vi.waitFor(() => expect(observer.getCurrentResult().data).toBe(1))
    hold()
    at(values, 0).goStale()
    await vi.waitFor(() => expect(values).toHaveLength(2))
    expect(observer.getCurrentResult()).toMatchObject({ data: 1, isFetching: true })
    expect(at(values, 0).isClosed).toBe(false)
    at(returns, 1)()
    await vi.waitFor(() => expect(observer.getCurrentResult().data).toBe(2))
    expect(values.map((value) => value.isClosed)).toEqual([true, false])
    expect(client.getQueryState(['todos'])?.dataUpdateCount).toBe(2)
    await afterRefetchWindow()
    expect(values).toHaveLength(2)
    stop()
  })

  it('starts each refetch at least REFETCH_WINDOW ms after the fetch before, when its value went stale while it ran', async () => {
    client = new QueryClient()
    const { call, values, startedAt, returns, hold } = telefunction()
    // `watch()` starts its window between this and `startedAt`.
    const fetchedAt: number[] = []
    const stopTiming = client.getQueryCache().subscribe((event) => {
      if (event.type === 'updated' && event.action.type === 'fetch') fetchedAt.push(performance.now())
    })
    const observer = new QueryObserver(client, { queryKey: ['todos'], queryFn: watch(call), staleTime: Infinity })
    const stop = observer.subscribe(() => {})
    await vi.waitFor(() => expect(observer.getCurrentResult().data).toBe(1))
    hold()
    at(values, 0).goStale()
    await vi.waitFor(() => expect(values).toHaveLength(2))
    // The rows change again while the refetch runs.
    at(values, 1).goStale()
    at(returns, 1)()
    await vi.waitFor(() => expect(values).toHaveLength(3))
    at(returns, 2)()
    await vi.waitFor(() => expect(observer.getCurrentResult().data).toBe(3))
    await afterRefetchWindow()
    expect(values).toHaveLength(3)
    expect(at(startedAt, 1) - at(fetchedAt, 0)).toBeGreaterThanOrEqual(REFETCH_WINDOW)
    expect(at(startedAt, 2) - at(fetchedAt, 1)).toBeGreaterThanOrEqual(REFETCH_WINDOW)
    stop()
    stopTiming()
  })

  it('marks a query no observer shows for the next mount once its Live went stale, and closes it, fetching nothing', async () => {
    vi.useFakeTimers({ toFake: ['performance', 'setTimeout', 'clearTimeout'] })
    onTestFinished(() => {
      vi.useRealTimers()
    })
    client = new QueryClient()
    const { call, values } = telefunction()
    const options = { queryKey: ['todos'], queryFn: watch(call), staleTime: Infinity }
    const observer = new QueryObserver(client, options)
    const stop = observer.subscribe(() => {})
    await vi.advanceTimersByTimeAsync(0)
    expect(observer.getCurrentResult().data).toBe(1)
    // A refetch waits for REFETCH_WINDOW as its last observer leaves.
    at(values, 0).goStale()
    stop()
    expect(at(values, 0).isClosed).toBe(true)
    expect(client.getQueryState(['todos'])).toMatchObject({ data: 1, isInvalidated: true, fetchStatus: 'idle' })
    await vi.advanceTimersByTimeAsync(REFETCH_WINDOW)
    expect(values).toHaveLength(1)
    const remounted = new QueryObserver(client, options)
    const stopRemounted = remounted.subscribe(() => {})
    await vi.advanceTimersByTimeAsync(0)
    expect(remounted.getCurrentResult().data).toBe(2)
    // Unmounted, before it went stale: closed once it does.
    stopRemounted()
    at(values, 1).goStale()
    expect(at(values, 1).isClosed).toBe(true)
    await vi.advanceTimersByTimeAsync(REFETCH_WINDOW)
    expect(values).toHaveLength(2)
  })

  it('fetches again once its fetch is persisted, when its Live went stale meanwhile', async () => {
    client = new QueryClient()
    const { call, values } = telefunction()
    const { promise: saved, resolve: save } = Promise.withResolvers<void>()
    const observer = new QueryObserver(client, {
      queryKey: ['todos'],
      queryFn: watch(call),
      staleTime: Number.POSITIVE_INFINITY,
      persister: async (queryFn, context) => {
        const data = await queryFn(context)
        await saved
        return data
      },
    })
    const stop = observer.subscribe(() => {})
    await vi.waitFor(() => expect(values).toHaveLength(1))
    at(values, 0).goStale()
    save()
    await vi.waitFor(() => expect(client.getQueryState(['todos'])?.dataUpdateCount).toBe(2))
    expect(client.getQueryData(['todos'])).toBe(2)
    expect(values.map((value) => value.isClosed)).toEqual([true, false])
    stop()
  })

  it('gives the query the error of a refetch its Live going stale started, and fetches no more', async () => {
    client = new QueryClient()
    const { call, values } = telefunction()
    const abort = Abort('no longer allowed')
    let calls = 0
    const options = {
      queryKey: ['todos'],
      queryFn: watch(async () => {
        if (++calls > 1) throw abort
        return call()
      }),
      staleTime: Infinity,
      retry: false,
    }
    const observer = new QueryObserver(client, options)
    const stop = observer.subscribe(() => {})
    await vi.waitFor(() => expect(observer.getCurrentResult().data).toBe(1))
    at(values, 0).goStale()
    await vi.waitFor(() => expect(observer.getCurrentResult().error).toBe(abort))
    expect(observer.getCurrentResult()).toMatchObject({ status: 'error', data: 1 })
    expect(at(values, 0).isClosed).toBe(true)
    await afterRefetchWindow()
    expect(calls).toBe(2)
    stop()
  })

  it('stops listening to the old value when a manual refetch asks the page to reload', async () => {
    client = new QueryClient()
    const live = new StandInLive(1)
    const error = new NetworkError('Reload the page.', false, { needsReload: true })
    const call = vi.fn<() => Promise<Live<number>>>().mockResolvedValueOnce(live).mockRejectedValue(error)
    const observer = new QueryObserver(client, { queryKey: ['todos'], queryFn: watch(call), retry: false })
    const stop = observer.subscribe(() => {})
    await vi.waitFor(() => expect(observer.getCurrentResult().data).toBe(1))
    expect((await observer.refetch()).error).toBe(error)
    expect(live.isClosed).toBe(true)
    live.goStale()
    await afterRefetchWindow()
    expect(call).toHaveBeenCalledTimes(2)
    stop()
  })

  it('fetches the query again when its queryFn calls a watch() function, as the one of a TanStack DB collection does', async () => {
    client = new QueryClient()
    const { call, values } = telefunction()
    const watched = watch(call)
    const queryFn = async (context: QueryFunctionContext) => ({ count: await watched(context) })
    const observer = new QueryObserver(client, { queryKey: ['todos'], queryFn })
    const stop = observer.subscribe(() => {})
    await vi.waitFor(() => expect(observer.getCurrentResult().data).toEqual({ count: 1 }))
    at(values, 0).goStale()
    await vi.waitFor(() => expect(observer.getCurrentResult().data).toEqual({ count: 2 }))
    stop()
  })

  it('refuses two watch() calls in one queryFn, and closes what they returned', async () => {
    client = new QueryClient()
    const { call, values } = telefunction()
    const queryFn = async (context: QueryFunctionContext) => [await watch(call)(context), await watch(call)(context)]
    await expect(client.fetchQuery({ queryKey: ['todos'], queryFn })).rejects.toThrow()
    await vi.waitFor(() => expect(values.map((value) => value.isClosed)).toEqual([true, true]))
  })

  it('takes the watch() of a re-render as the queryFn while a persister restores the fetch of the one before', async () => {
    client = new QueryClient()
    const { call, values } = telefunction()
    const { promise: restored, resolve: restore } = Promise.withResolvers<void>()
    const persister = async <T, C>(queryFn: (context: C) => T | Promise<T>, context: C) => {
      await restored
      return queryFn(context)
    }
    const options = () => ({ queryKey: ['todos'], queryFn: watch(call), staleTime: Infinity, persister })
    const observer = new QueryObserver(client, options())
    const stop = observer.subscribe(() => {})
    observer.setOptions(options())
    restore()
    await vi.waitFor(() => expect(observer.getCurrentResult().data).toBe(1))
    at(values, 0).goStale()
    await vi.waitFor(() => expect(observer.getCurrentResult().data).toBe(2))
    stop()
  })

  it('closes the previous value of a query that another copy of the package fetched', async () => {
    client = new QueryClient()
    vi.resetModules()
    const { watch: watchOfCopy } = await import('./watch.js')
    const { call, values } = telefunction()
    const subscribe = vi.spyOn(client.getQueryCache(), 'subscribe')
    await client.fetchQuery({ queryKey: ['todos'], queryFn: watch(call) })
    await client.fetchQuery({ queryKey: ['todos'], queryFn: watchOfCopy(call) })
    expect(values.map((value) => value.isClosed)).toEqual([true, false])
    // Both copies hand their values to one watcher of the client's cache.
    expect(subscribe).toHaveBeenCalledOnce()
    // The closed one keeps no callbacks: its going stale doesn't refetch.
    expect(at(values, 0).staleCallbacks.size).toBe(0)
    client.clear()
    expect(values.map((value) => value.isClosed)).toEqual([true, true])
  })

  it('refetches a query with its own queryHash, and closes its value as it leaves the cache', async () => {
    client = new QueryClient()
    const { call, values } = telefunction()
    const observer = new QueryObserver(client, {
      queryKey: ['todos'],
      queryHash: 'todos-v1',
      queryFn: watch(call),
      staleTime: Number.POSITIVE_INFINITY,
    })
    const stop = observer.subscribe(() => {})
    await vi.waitFor(() => expect(values).toHaveLength(1))
    at(values, 0).goStale()
    await vi.waitFor(() => expect(observer.getCurrentResult().data).toBe(2))
    stop()
    client.removeQueries({ queryKey: ['todos'] })
    expect(values.map((value) => value.isClosed)).toEqual([true, true])
    expect(at(values, 1).staleCallbacks.size).toBe(0)
  })

  it('gives the query the error its value closed with', async () => {
    client = new QueryClient()
    const { call, values } = telefunction()
    const observer = new QueryObserver(client, { queryKey: ['todos'], queryFn: watch(call), staleTime: Infinity })
    const stop = observer.subscribe(() => {})
    await vi.waitFor(() => expect(values).toHaveLength(1))
    const abort = Abort('no longer allowed')
    void at(values, 0).end(abort)
    await vi.waitFor(() => expect(observer.getCurrentResult().error).toBe(abort))
    expect(observer.getCurrentResult().status).toBe('error')
    stop()
  })

  it("rejects a query with staleTime: 'static', set on its observer or on its client's defaults", async () => {
    const { call, values } = telefunction()
    client = new QueryClient()
    const observer = new QueryObserver(client, {
      queryKey: ['todos'],
      queryFn: watch(call),
      staleTime: 'static',
      retry: false,
    })
    const stop = observer.subscribe(() => {})
    await vi.waitFor(() => expect(observer.getCurrentResult().status).toBe('error'))
    stop()
    client.clear()
    client = new QueryClient({ defaultOptions: { queries: { staleTime: 'static' } } })
    await expect(client.fetchQuery({ queryKey: ['todos'], queryFn: watch(call) })).rejects.toThrow()
    expect(values).toHaveLength(0)
  })

  it('keys a query by the hash its client makes with its queryKeyHashFn', async () => {
    const queryKeyHashFn = (key: unknown) => JSON.stringify(key, (_, v) => (typeof v === 'bigint' ? String(v) : v))
    client = new QueryClient({ defaultOptions: { queries: { queryKeyHashFn } } })
    const { call, values } = telefunction()
    expect(await client.fetchQuery({ queryKey: ['todo', BigInt(1)], queryFn: watch(call) })).toBe(1)
    client.clear()
    expect(at(values, 0).isClosed).toBe(true)
  })
  it('refetches each query sharing one queryKey array, and closes the value of each as it leaves the cache', async () => {
    client = new QueryClient()
    const queryKey = ['todos']
    const a = telefunction()
    const b = telefunction()
    const stops = [
      new QueryObserver(client, { queryKey, queryHash: 'a', queryFn: watch(a.call), staleTime: Infinity }),
      new QueryObserver(client, { queryKey, queryHash: 'b', queryFn: watch(b.call), staleTime: Infinity }),
    ].map((observer) => observer.subscribe(() => {}))
    const cache = client.getQueryCache()
    await vi.waitFor(() => expect([cache.get('a')?.state.data, cache.get('b')?.state.data]).toEqual([1, 1]))
    at(b.values, 0).goStale()
    await vi.waitFor(() => expect(cache.get('b')?.state.data).toBe(2))
    expect(a.values).toHaveLength(1)
    at(a.values, 0).goStale()
    await vi.waitFor(() => expect(cache.get('a')?.state.data).toBe(2))
    expect(b.values).toHaveLength(2)
    for (const stop of stops) stop()
    client.removeQueries({ predicate: (query) => query.queryHash === 'a' })
    expect([at(a.values, 1).isClosed, at(b.values, 1).isClosed]).toEqual([true, false])
    client.removeQueries({ predicate: (query) => query.queryHash === 'b' })
    expect(at(b.values, 1).isClosed).toBe(true)
  })

  it('keeps the error its value closed with while a refetch was being persisted, once the refetch is cancelled', async () => {
    client = new QueryClient()
    const { call, values } = telefunction()
    const { saves, persister } = persisted()
    const options = { queryKey: ['todos'], queryFn: watch(call), staleTime: Infinity, persister }
    const observer = new QueryObserver(client, options)
    const stop = observer.subscribe(() => {})
    await vi.waitFor(() => expect(saves).toHaveLength(1))
    at(saves, 0).resolve()
    await vi.waitFor(() => expect(observer.getCurrentResult().data).toBe(1))
    void observer.refetch()
    await vi.waitFor(() => expect(saves).toHaveLength(2))
    const abort = Abort('no longer allowed')
    void at(values, 0).end(abort)
    stop()
    at(saves, 1).resolve()
    await vi.waitFor(() => expect(at(values, 1).isClosed).toBe(true))
    await nextTask()
    expect(client.getQueryState(['todos'])?.status).toBe('error')
    expect(client.getQueryState(['todos'])?.error).toBe(abort)
    // No value keeps it up to date: the next mount fetches it again.
    const stopRemounted = new QueryObserver(client, options).subscribe(() => {})
    await vi.waitFor(() => expect(values).toHaveLength(3))
    stopRemounted()
  })

  it('keeps its value when a refetch is cancelled while it is being persisted, and refetches once it went stale', async () => {
    client = new QueryClient()
    const { call, values } = telefunction()
    const saves: (() => void)[] = []
    const options = {
      queryKey: ['todos'],
      queryFn: watch(call),
      staleTime: Number.POSITIVE_INFINITY,
      persister: async (queryFn: QueryFunction, context: QueryFunctionContext) => {
        const data = await queryFn(context)
        await new Promise<void>((resolve) => saves.push(resolve))
        return data
      },
    }
    const observer = new QueryObserver(client, options)
    const stop = observer.subscribe(() => {})
    await vi.waitFor(() => expect(saves).toHaveLength(1))
    at(saves, 0)()
    await vi.waitFor(() => expect(observer.getCurrentResult().data).toBe(1))
    void observer.refetch()
    await vi.waitFor(() => expect(saves).toHaveLength(2))
    // Its last observer leaves: TanStack Query cancels the refetch.
    stop()
    at(saves, 1)()
    await vi.waitFor(() => expect(at(values, 1).isClosed).toBe(true))
    expect(at(values, 0).isClosed).toBe(false)
    const remounted = new QueryObserver(client, options)
    const stopRemounted = remounted.subscribe(() => {})
    expect(remounted.getCurrentResult()).toMatchObject({ data: 1, status: 'success' })
    at(values, 0).goStale()
    await vi.waitFor(() => expect(saves).toHaveLength(3))
    at(saves, 2)()
    await vi.waitFor(() => expect(remounted.getCurrentResult().data).toBe(3))
    expect(values.map((value) => value.isClosed)).toEqual([true, true, false])
    stopRemounted()
  })

  it('keeps the data of a refetch when the previous value goes stale, or closes with an error, before it returns', async () => {
    for (const outgoing of [
      (value: StandInLive) => value.goStale(),
      (value: StandInLive) => value.end(Abort('denied')),
    ]) {
      client = new QueryClient()
      const { call, values, returns, hold } = telefunction()
      const observer = new QueryObserver(client, { queryKey: ['todos'], queryFn: watch(call), staleTime: Infinity })
      const { results, stop } = shown(observer)
      await vi.waitFor(() => expect(observer.getCurrentResult().data).toBe(1))
      hold()
      void observer.refetch()
      await vi.waitFor(() => expect(values).toHaveLength(2))
      void outgoing(at(values, 0))
      at(returns, 1)()
      await vi.waitFor(() => expect(observer.getCurrentResult().data).toBe(2))
      await nextTask()
      expect(client.getQueryState(['todos'])).toMatchObject({ status: 'success', data: 2, error: null })
      expect(results.slice(results.indexOf(2))).toEqual(results.slice(results.indexOf(2)).map(() => 2))
      expect(values.map((value) => value.isClosed)).toEqual([true, false])
      await afterRefetchWindow()
      expect(values).toHaveLength(2)
      stop()
      client.clear()
    }
  })

  it('closes its value that went stale while a refetch was being persisted, once its last observer cancels the refetch', async () => {
    client = new QueryClient()
    const { call, values } = telefunction()
    const { saves, persister } = persisted()
    const observer = new QueryObserver(client, {
      queryKey: ['todos'],
      queryFn: watch(call),
      staleTime: Infinity,
      persister,
    })
    const stop = observer.subscribe(() => {})
    await vi.waitFor(() => expect(saves).toHaveLength(1))
    at(saves, 0).resolve()
    await vi.waitFor(() => expect(observer.getCurrentResult().data).toBe(1))
    void observer.refetch()
    await vi.waitFor(() => expect(saves).toHaveLength(2))
    // The app's own write isn't the refetch's.
    client.setQueryData(['todos'], 5)
    at(values, 0).goStale()
    // Its last observer leaves: TanStack Query cancels the refetch.
    stop()
    at(saves, 1).resolve()
    await vi.waitFor(() => expect(values.map((value) => value.isClosed)).toEqual([true, true]))
    expect(client.getQueryState(['todos'])).toMatchObject({ data: 5, isInvalidated: true, fetchStatus: 'idle' })
    await afterRefetchWindow()
    expect(values).toHaveLength(2)
  })

  it('closes its value that went stale while a refetch ran, and what the refetch returns, once the refetch is cancelled', async () => {
    client = new QueryClient()
    const { call, values, returns, hold } = telefunction()
    const observer = new QueryObserver(client, { queryKey: ['todos'], queryFn: watch(call), staleTime: Infinity })
    const stop = observer.subscribe(() => {})
    await vi.waitFor(() => expect(observer.getCurrentResult().data).toBe(1))
    hold()
    void observer.refetch()
    await vi.waitFor(() => expect(values).toHaveLength(2))
    at(values, 0).goStale()
    // The refetch still runs: it takes over from the stale value.
    expect(client.getQueryState(['todos'])).toMatchObject({ data: 1, fetchStatus: 'fetching' })
    expect(at(values, 0).isClosed).toBe(false)
    stop()
    await vi.waitFor(() => expect(at(values, 0).isClosed).toBe(true))
    expect(client.getQueryState(['todos'])?.isInvalidated).toBe(true)
    at(returns, 1)()
    await vi.waitFor(() => expect(at(values, 1).isClosed).toBe(true))
    expect(values).toHaveLength(2)
  })

  it("doesn't call the telefunction of a fetch cancelled before its persister calls the queryFn", async () => {
    client = new QueryClient()
    const { call, values } = telefunction()
    const { promise: restored, resolve: restore } = Promise.withResolvers<void>()
    const observer = new QueryObserver(client, {
      queryKey: ['todos'],
      queryFn: watch(call),
      persister: async <T, C>(queryFn: (context: C) => T | Promise<T>, context: C) => {
        await restored
        return queryFn(context)
      },
    })
    const stop = observer.subscribe(() => {})
    await client.cancelQueries({ queryKey: ['todos'] })
    restore()
    await nextTask()
    expect(values).toHaveLength(0)
    stop()
  })

  it('gives the query the error a refetched value closed with while it was being persisted, not a refetch', async () => {
    client = new QueryClient()
    const { call, values } = telefunction()
    const { saves, persister } = persisted()
    const observer = new QueryObserver(client, {
      queryKey: ['todos'],
      queryFn: watch(call),
      staleTime: Infinity,
      persister,
    })
    const stop = observer.subscribe(() => {})
    await vi.waitFor(() => expect(saves).toHaveLength(1))
    at(saves, 0).resolve()
    await vi.waitFor(() => expect(observer.getCurrentResult().data).toBe(1))
    void observer.refetch()
    await vi.waitFor(() => expect(saves).toHaveLength(2))
    const abort = Abort('denied')
    at(values, 1).goStale()
    void at(values, 1).end(abort)
    at(saves, 1).resolve()
    await vi.waitFor(() => expect(observer.getCurrentResult().error).toBe(abort))
    expect(at(values, 0).isClosed).toBe(true)
    await afterRefetchWindow()
    expect(values).toHaveLength(2)
    stop()
  })

  it("keeps its value when a refetch's persister fails, and the refetch's error unless the value went stale", async () => {
    for (const stale of [false, true]) {
      client = new QueryClient()
      const { call, values } = telefunction()
      const { saves, persister } = persisted()
      const options = { queryKey: ['todos'], queryFn: watch(call), staleTime: Infinity, retry: false, persister }
      const observer = new QueryObserver(client, options)
      const stop = observer.subscribe(() => {})
      await vi.waitFor(() => expect(saves).toHaveLength(1))
      at(saves, 0).resolve()
      await vi.waitFor(() => expect(observer.getCurrentResult().data).toBe(1))
      void observer.refetch()
      await vi.waitFor(() => expect(saves).toHaveLength(2))
      if (stale) at(values, 0).goStale()
      at(saves, 1).reject(new Error('disk full'))
      await vi.waitFor(() => expect(at(values, 1).isClosed).toBe(true))
      await nextTask()
      expect(client.getQueryState(['todos'])).toMatchObject({ status: 'error', data: 1, error: new Error('disk full') })
      expect(at(values, 0).isClosed).toBe(false)
      if (stale) {
        // The refetch it going stale starts once the window since the failed one passed.
        await vi.waitFor(() => expect(saves).toHaveLength(3))
        at(saves, 2).resolve()
        await vi.waitFor(() => expect(client.getQueryState(['todos'])).toMatchObject({ status: 'success', data: 3 }))
        expect(values.map((value) => value.isClosed)).toEqual([true, true, false])
      }
      stop()
      client.clear()
    }
  })

  it('keeps the data of a refetch when the previous value goes stale right after it is stored', async () => {
    client = new QueryClient()
    const { call, values } = telefunction()
    const observer = new QueryObserver(client, { queryKey: ['todos'], queryFn: watch(call), staleTime: Infinity })
    const stop = observer.subscribe(() => {})
    await vi.waitFor(() => expect(observer.getCurrentResult().data).toBe(1))
    client.getQueryCache().subscribe((event) => {
      if (event.type === 'updated' && event.action.type === 'success') queueMicrotask(() => at(values, 0).goStale())
    })
    await observer.refetch()
    await afterRefetchWindow()
    expect(client.getQueryData(['todos'])).toBe(2)
    expect(values.map((value) => value.isClosed)).toEqual([true, false])
    stop()
  })

  it('hands the query over to each refetch, when one starts as the one before it is stored', async () => {
    client = new QueryClient()
    const { call, values, returns, hold } = telefunction()
    const observer = new QueryObserver(client, { queryKey: ['todos'], queryFn: watch(call), staleTime: Infinity })
    // An observer fetching again as it gets the data of the refetch: TanStack Query tells observers before its cache.
    let refetched = false
    const stop = observer.subscribe((result) => {
      if (result.data !== 2 || refetched) return
      refetched = true
      void observer.refetch()
    })
    await vi.waitFor(() => expect(observer.getCurrentResult().data).toBe(1))
    hold()
    void observer.refetch()
    await vi.waitFor(() => expect(values).toHaveLength(2))
    at(returns, 1)()
    await vi.waitFor(() => expect(values).toHaveLength(3))
    expect(values.map((value) => value.isClosed)).toEqual([true, false, false])
    at(values, 1).goStale()
    at(returns, 2)()
    await vi.waitFor(() => expect(observer.getCurrentResult().data).toBe(3))
    await afterRefetchWindow()
    expect(client.getQueryData(['todos'])).toBe(3)
    expect(values.map((value) => value.isClosed)).toEqual([true, true, false])
    stop()
  })

  it('closes the value of a failed attempt, and keeps the value of the attempt TanStack Query retried', async () => {
    client = new QueryClient()
    const { call, values, returns, hold } = telefunction()
    const observer = new QueryObserver(client, {
      queryKey: ['todos'],
      queryFn: watch(call),
      staleTime: Infinity,
      retry: 1,
      retryDelay: 0,
      persister: async <T, C>(queryFn: (context: C) => T | Promise<T>, context: C) => {
        const data = await queryFn(context)
        if (values.length === 1) {
          hold()
          throw new Error('disk full')
        }
        return data
      },
    })
    const stop = observer.subscribe(() => {})
    await vi.waitFor(() => expect(values).toHaveLength(2))
    expect(at(values, 0).isClosed).toBe(true)
    at(returns, 1)()
    await vi.waitFor(() => expect(observer.getCurrentResult().data).toBe(2))
    expect(values.map((value) => value.isClosed)).toEqual([true, false])
    at(values, 1).goStale()
    await vi.waitFor(() => expect(values).toHaveLength(3))
    at(returns, 2)()
    await vi.waitFor(() => expect(observer.getCurrentResult().data).toBe(3))
    stop()
  })

  it('fetches again on remount when a refetch is cancelled before returning after the previous value closed', async () => {
    for (const rejects of [false, true]) {
      client = new QueryClient()
      const { call, values, returns, hold } = telefunction()
      const options = {
        queryKey: ['todos'],
        queryFn: watch(async () => {
          const value = await call()
          if (rejects && values.length === 2) throw Abort('cancelled')
          return value
        }),
        staleTime: Infinity,
      }
      const observer = new QueryObserver(client, options)
      const stop = observer.subscribe(() => {})
      await vi.waitFor(() => expect(observer.getCurrentResult().data).toBe(1))
      hold()
      void observer.refetch()
      await vi.waitFor(() => expect(values).toHaveLength(2))
      void at(values, 0).end(Abort('denied'))
      // Its last observer leaves before the refetch's call returns: TanStack Query cancels the refetch.
      stop()
      at(returns, 1)()
      if (!rejects) await vi.waitFor(() => expect(at(values, 1).isClosed).toBe(true))
      const remounted = new QueryObserver(client, options)
      const stopRemounted = remounted.subscribe(() => {})
      await vi.waitFor(() => expect(values).toHaveLength(3))
      at(returns, 2)()
      await vi.waitFor(() => expect(remounted.getCurrentResult().data).toBe(3))
      at(values, 2).goStale()
      await vi.waitFor(() => expect(values).toHaveLength(4))
      at(returns, 3)()
      await vi.waitFor(() => expect(remounted.getCurrentResult().data).toBe(4))
      stopRemounted()
      client.clear()
    }
  })

  it('does not subscribe for hydration after a cancelled or removed SSR fetch returns late', async () => {
    vi.stubGlobal('window', undefined)
    try {
      client = new QueryClient()
      const gate = Promise.withResolvers<void>()
      const pending = client
        .fetchQuery({
          queryKey: ['later'],
          queryFn: watch(async () => {
            await gate.promise
            return new StandInLive(1)
          }),
        })
        .catch(() => {})
      await nextTask()
      await client.cancelQueries()
      gate.resolve()
      await pending
      await nextTask()
      await client.fetchQuery({ queryKey: ['later'], queryFn: async () => 2, staleTime: Infinity })
      let calls = 0
      await client.fetchQuery({
        queryKey: ['later'],
        queryFn: async () => {
          calls++
          return 2
        },
        staleTime: Infinity,
      })
      expect(calls).toBe(0)

      // Removal before a late SSR fetch resolves leaves no cache listener behind.
      const removeGate = Promise.withResolvers<void>()
      const removed = client
        .fetchQuery({
          queryKey: ['removed'],
          queryFn: watch(async () => {
            await removeGate.promise
            return new StandInLive(1)
          }),
        })
        .catch(() => {})
      await nextTask()
      client.removeQueries({ queryKey: ['removed'] })
      removeGate.resolve()
      await removed
      await nextTask()
      expect(client.getQueryCache().hasListeners()).toBe(false)
    } finally {
      vi.stubGlobal('window', globalThis)
    }
  })

  it('fetches again on remount when a refetch is cancelled during retry backoff after the previous value closed', async () => {
    client = new QueryClient()
    const { call, values, returns, hold } = telefunction()
    let attempts = 0
    const options = {
      queryKey: ['todos'],
      queryFn: watch(async () => {
        attempts++
        const value = await call()
        if (attempts === 2) throw new Error('offline')
        return value
      }),
      staleTime: Infinity,
      retry: 1,
      retryDelay: 500,
    }
    const observer = new QueryObserver(client, options)
    const stop = observer.subscribe(() => {})
    await vi.waitFor(() => expect(observer.getCurrentResult().data).toBe(1))
    hold()
    void observer.refetch()
    await vi.waitFor(() => expect(values).toHaveLength(2))
    void at(values, 0).end(Abort('denied'))
    at(returns, 1)()
    await vi.waitFor(() => expect(observer.getCurrentResult().failureCount).toBe(1))
    // Its last observer leaves during the retry delay: TanStack Query cancels the fetch.
    stop()
    await nextTask()
    expect(client.getQueryState(['todos'])?.isInvalidated).toBe(true)
    const remounted = new QueryObserver(client, options)
    const stopRemounted = remounted.subscribe(() => {})
    await vi.waitFor(() => expect(values).toHaveLength(3))
    at(returns, 2)()
    await vi.waitFor(() => expect(remounted.getCurrentResult().data).toBe(3))
    at(values, 2).goStale()
    await vi.waitFor(() => expect(values).toHaveLength(4))
    at(returns, 3)()
    await vi.waitFor(() => expect(remounted.getCurrentResult().data).toBe(4))
    stopRemounted()
  })

  it('keeps the data of optimistic updates that cancelled its refetch until their mutations end, then fetches it again', async () => {
    for (const cancelled of ['while calling', 'while persisting'] as const) {
      client = new QueryClient()
      const { call, values, returns, hold } = telefunction()
      const persisted = Promise.withResolvers<void>()
      const observer = new QueryObserver(client, {
        queryKey: ['todos'],
        queryFn: watch(call),
        staleTime: Infinity,
        retry: false,
        persister: async <T, C>(queryFn: (context: C) => T | Promise<T>, context: C) => {
          const data = await queryFn(context)
          if (values.length === 2 && cancelled === 'while persisting') await persisted.promise
          return data
        },
      })
      const stop = observer.subscribe(() => {})
      await vi.waitFor(() => expect(observer.getCurrentResult().data).toBe(1))
      if (cancelled === 'while calling') hold()
      at(values, 0).goStale()
      await vi.waitFor(() => expect(values).toHaveLength(2))
      await nextTask()
      // An upload elsewhere on the page, which nothing here waits for.
      void new MutationObserver(client, { mutationFn: () => new Promise(() => {}) }).mutate()
      const save = async (data: number) => {
        const saved = Promise.withResolvers<void>()
        const mutation = new MutationObserver(client, {
          mutationFn: () => saved.promise,
          onMutate: async () => {
            await client.cancelQueries({ queryKey: ['todos'] })
            client.setQueryData(['todos'], data)
          },
        })
        void mutation.mutate()
        await vi.waitFor(() => expect(client.getQueryData(['todos'])).toBe(data))
        return saved
      }
      const first = await save(998)
      const second = await save(999)
      if (cancelled === 'while calling') at(returns, 1)()
      persisted.resolve()
      first.resolve()
      await afterRefetchWindow()
      expect(client.getQueryData(['todos'])).toBe(999)
      expect(values).toHaveLength(2)
      second.resolve()
      await vi.waitFor(() => expect(values).toHaveLength(3))
      if (cancelled === 'while calling') at(returns, 2)()
      await vi.waitFor(() => expect(client.getQueryData(['todos'])).toBe(3))
      expect(values.map((value) => value.isClosed)).toEqual([true, true, false])
      stop()
      client.clear()
    }
  })

  it("fetches it again once the server can be reached, after a refetch and its retries couldn't", async () => {
    const { call, values } = telefunction()
    let away = 0
    const observer = new QueryObserver(client, {
      queryKey: ['todos'],
      queryFn: watch(async () => {
        if (away > 0) {
          away--
          throw new NetworkError('No Server Connection', false)
        }
        return call()
      }),
      staleTime: Infinity,
      retry: 1,
      retryDelay: 0,
    })
    const stop = observer.subscribe(() => {})
    await vi.waitFor(() => expect(observer.getCurrentResult().data).toBe(1))
    away = 2
    at(values, 0).goStale()
    await vi.waitFor(() => expect(observer.getCurrentResult().status).toBe('error'))
    expect(at(values, 0).isClosed).toBe(false)
    await vi.waitFor(() => expect(observer.getCurrentResult()).toMatchObject({ status: 'success', data: 2 }))
    expect(at(values, 0).isClosed).toBe(true)
    stop()
  })

  it('lets go of its value, and fetches no more, when a persister answers its refetch from its cache', async () => {
    client = new QueryClient()
    client.mount()
    const { call, values } = telefunction()
    let hits = 0
    const observer = new QueryObserver(client, {
      queryKey: ['todos'],
      queryFn: watch(call),
      staleTime: Infinity,
      networkMode: 'offlineFirst',
      // Offline, it answers with the data the query holds.
      persister: async <T, C>(queryFn: (context: C) => T | Promise<T>, context: C, query: Query) => {
        if (onlineManager.isOnline()) return queryFn(context)
        if (++hits > 1) throw new Error('Second cache hit')
        return query.state.data as T
      },
    })
    const stop = observer.subscribe(() => {})
    await vi.waitFor(() => expect(observer.getCurrentResult().data).toBe(1))
    onlineManager.setOnline(false)
    try {
      at(values, 0).goStale()
      await vi.waitFor(() => expect(hits).toBe(1))
      await afterRefetchWindow()
      expect(hits).toBe(1)
      expect(at(values, 0).isClosed).toBe(true)
      expect(client.getQueryState(['todos'])).toMatchObject({ data: 1, isInvalidated: true, fetchStatus: 'idle' })
    } finally {
      onlineManager.setOnline(true)
    }
    // Back online, TanStack Query fetches it again, which makes it live again.
    await vi.waitFor(() => expect(observer.getCurrentResult().data).toBe(2))
    at(values, 1).goStale()
    await vi.waitFor(() => expect(observer.getCurrentResult().data).toBe(3))
    stop()
    client.unmount()
  })

  // With and without a render passing a new watch() before the other observer mounts, which may leave before the
  // persister restores.
  it.each([
    { isRendered: false, isLeft: false },
    { isRendered: false, isLeft: true },
    { isRendered: true, isLeft: false },
    { isRendered: true, isLeft: true },
  ])(
    'refetches a watched query while another observer of its key is disabled or skips, mounted as its persister restores (rendered: $isRendered, left: $isLeft)',
    async ({ isRendered, isLeft }) => {
      const cases = [
        { defaultOptions: undefined, other: { queryFn: skipToken } },
        { defaultOptions: undefined, other: { enabled: false } },
        {
          defaultOptions: { queries: { queryFn: () => 999, retry: false } },
          other: { enabled: false },
        },
        { defaultOptions: undefined, other: { enabled: false, queryFn: () => 999 } },
      ] as const
      for (const { defaultOptions, other } of cases) {
        client = new QueryClient({ defaultOptions })
        const { call, values } = telefunction()
        const restored = Promise.withResolvers<void>()
        const options = () => ({
          queryKey: ['todos'],
          queryFn: watch(call),
          staleTime: Infinity,
          retry: false,
          persister: async <T, C>(queryFn: (context: C) => T | Promise<T>, context: C) => {
            await restored.promise
            return queryFn(context)
          },
        })
        const observer = new QueryObserver(client, options())
        const stop = observer.subscribe(() => {})
        if (isRendered) observer.setOptions(options())
        const stopOther = new QueryObserver(client, { queryKey: ['todos'], staleTime: Infinity, ...other }).subscribe(
          () => {},
        )
        if (isLeft) stopOther()
        restored.resolve()
        await vi.waitFor(() => expect(observer.getCurrentResult().data).toBe(1))
        at(values, 0).goStale()
        await vi.waitFor(() => expect(observer.getCurrentResult().data).toBe(2))
        expect(values.map((value) => value.isClosed)).toEqual([true, false])
        if (!isLeft) stopOther()
        stop()
        client.clear()
      }
    },
  )
})

describe('watch() in an infinite query', () => {
  /** A list of the numbers `from` holds, two a page, each page's parameter the last number of the page before: the
   *  `Live`s `onGetNumbers()` returned by parameter, the parameters it was called with since the last `calls()`, the
   *  observer showing its pages, and what holds its answers until the function it returns is called. */
  function numbers(from: number[], options: { maxPages?: number } = {}) {
    client = new QueryClient()
    const lives = new Map<number, StandInLive<number[]>>()
    const params: number[] = []
    let answering = Promise.resolve()
    const onGetNumbers = async (list: string, after: number): Promise<Live<number[]>> => {
      expect(list).toBe('numbers')
      params.push(after)
      await answering
      const live = new StandInLive(from.filter((n) => n > after).slice(0, 2))
      lives.set(after, live)
      return live
    }
    const observer = new InfiniteQueryObserver(client, {
      queryKey: ['numbers'],
      queryFn: watch(onGetNumbers, 'numbers'),
      initialPageParam: 0,
      getNextPageParam: (page: number[]) => page.at(-1),
      staleTime: Infinity,
      ...options,
    })
    const stop = observer.subscribe(() => {})
    onTestFinished(stop)
    const pages = () => observer.getCurrentResult().data?.pages
    const liveOf = (after: number) => {
      const live = lives.get(after)
      assert(live)
      return live
    }
    /** Shows three pages. */
    const showThree = async () => {
      await vi.waitFor(() => expect(pages()).toHaveLength(1))
      await observer.fetchNextPage()
      await observer.fetchNextPage()
    }
    const hold = () => {
      const { promise, resolve } = Promise.withResolvers<void>()
      answering = promise
      return resolve
    }
    return { from, observer, pages, liveOf, showThree, hold, calls: () => params.splice(0) }
  }

  it('fetches again only the page whose Live went stale', async () => {
    const { from, pages, liveOf, showThree, calls } = numbers([1, 2, 3, 5, 6, 7])
    await showThree()
    expect(pages()).toEqual([
      [1, 2],
      [3, 5],
      [6, 7],
    ])
    expect(calls()).toEqual([0, 2, 5])
    const [first, second, third] = [liveOf(0), liveOf(2), liveOf(5)]
    from.splice(2, 1, 4)
    second.goStale()
    await vi.waitFor(() =>
      expect(pages()).toEqual([
        [1, 2],
        [4, 5],
        [6, 7],
      ]),
    )
    expect(calls()).toEqual([2])
    expect([first, second, third].map((live) => live.isClosed)).toEqual([false, true, false])
  })

  it('fetches the pages after it again too once their parameters changed', async () => {
    const { from, pages, liveOf, showThree, calls } = numbers([1, 2, 3, 5, 6, 7])
    await showThree()
    calls()
    const [second, third] = [liveOf(2), liveOf(5)]
    from.splice(3, 0, 4)
    second.goStale()
    await vi.waitFor(() =>
      expect(pages()).toEqual([
        [1, 2],
        [3, 4],
        [5, 6],
      ]),
    )
    expect(calls()).toEqual([2, 4])
    expect(third.isClosed).toBe(true)
  })

  it('fetches every page again when the app asks to', async () => {
    const { observer, showThree, calls } = numbers([1, 2, 3, 4, 5, 6])
    await showThree()
    calls()
    await observer.refetch()
    expect(calls()).toEqual([0, 2, 4])
  })

  it('fetches the page whose Live went stale again when fetchNextPage() with no next page cancels its refetch', async () => {
    const { from, observer, pages, liveOf, showThree, hold, calls } = numbers([1, 3, 4, 5])
    await showThree()
    calls()
    const answer = hold()
    from[0] = 2
    liveOf(0).goStale()
    await vi.waitFor(() => expect(calls()).toEqual([0]))
    await observer.fetchNextPage()
    expect(pages()).toEqual([[1, 3], [4, 5], []])
    answer()
    await vi.waitFor(() => expect(pages()).toEqual([[2, 3], [4, 5], []]))
  })

  it('closes the Live of a page that left for maxPages', async () => {
    const { pages, liveOf, showThree } = numbers([1, 2, 3, 4, 5, 6], { maxPages: 2 })
    await showThree()
    expect(pages()).toEqual([
      [3, 4],
      [5, 6],
    ])
    expect([0, 2, 4].map((after) => liveOf(after).isClosed)).toEqual([true, false, false])
  })
})
