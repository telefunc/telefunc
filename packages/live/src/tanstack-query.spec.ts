// A real QueryClient runs the adapter; the telefunction is a stand-in returning a `Live` that changes as one in the
// browser does once it fetched itself again.

import { QueryClient, type QueryFunction, type QueryFunctionContext, QueryObserver } from '@tanstack/query-core'
import { Abort } from 'telefunc/client'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import type { Live, LiveCloseCallback } from './live.js'
import { watch } from './tanstack-query.js'

class StandInLive implements Live<number> {
  data: number
  readonly closed: Promise<Error | null>
  readonly changeCallbacks = new Set<() => void>()
  readonly closeCallbacks = new Set<LiveCloseCallback>()
  private ended: { err: Error | null } | undefined
  private resolveClosed!: (err: Error | null) => void
  constructor(data: number) {
    this.data = data
    this.closed = new Promise((resolve) => (this.resolveClosed = resolve))
  }
  get isClosed() {
    return this.ended !== undefined
  }
  onChange = (callback: () => void, opts?: { signal?: AbortSignal }) => add(this.changeCallbacks, callback, opts)
  onClose = (callback: LiveCloseCallback, opts?: { signal?: AbortSignal }) => {
    if (!this.ended) return add(this.closeCallbacks, callback, opts)
    void callback(this.ended.err)
    return () => {}
  }
  close = () => this.end(null)
  /** It fetched itself again. */
  change(data: number) {
    this.data = data
    for (const callback of [...this.changeCallbacks]) callback()
  }
  end(err: Error | null) {
    if (!this.ended) {
      this.ended = { err }
      for (const callback of [...this.closeCallbacks]) void callback(err)
      this.resolveClosed(err)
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

/** A telefunction whose n-th call returns a `Live` of `n`. */
function telefunction() {
  const values: StandInLive[] = []
  const call = async (): Promise<Live<number>> => {
    const value = new StandInLive(values.length + 1)
    values.push(value)
    return value
  }
  return { call, values }
}

/** Lets watch() bind the values its fetches got: it does once TanStack Query stored their data. */
function bound() {
  return new Promise((resolve) => setTimeout(resolve, 0))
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
  it('sets the data its Live changes to, without fetching it again', async () => {
    client = new QueryClient()
    const { call, values } = telefunction()
    const observer = new QueryObserver(client, { queryKey: ['todos'], queryFn: watch(call), staleTime: Infinity })
    const stop = observer.subscribe(() => {})
    await vi.waitFor(() => expect(observer.getCurrentResult().data).toBe(1))
    values[0]!.change(7)
    await vi.waitFor(() => expect(observer.getCurrentResult().data).toBe(7))
    expect(values).toHaveLength(1)
    expect(client.getQueryState(['todos'])?.dataUpdateCount).toBe(2)
    stop()
  })

  it('keeps a change made while its fetch is still being persisted', async () => {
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
    values[0]!.change(7)
    save()
    await vi.waitFor(() => expect(client.getQueryState(['todos'])?.dataUpdateCount).toBe(2))
    expect(client.getQueryData(['todos'])).toBe(7)
    expect(values).toHaveLength(1)
    stop()
  })

  it('closes the previous value of a query that another copy of the package fetched', async () => {
    client = new QueryClient()
    const { watch: watchOfCopy } = await import('./tanstack-query.js?copy')
    const { call, values } = telefunction()
    await client.fetchQuery({ queryKey: ['todos'], queryFn: watch(call) })
    await client.fetchQuery({ queryKey: ['todos'], queryFn: watchOfCopy(call) })
    await bound()
    expect(values.map((value) => value.isClosed)).toEqual([true, false])
    // The closed one's callbacks are gone: a change of it no longer sets the data.
    expect(values[0]!.changeCallbacks.size).toBe(0)
    client.clear()
    expect(values.map((value) => value.isClosed)).toEqual([true, true])
  })

  it('sets the data of a query with its own queryHash, and closes its value as it leaves the cache', async () => {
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
    values[0]!.change(7)
    await vi.waitFor(() => expect(observer.getCurrentResult().data).toBe(7))
    stop()
    client.removeQueries({ queryKey: ['todos'] })
    expect(values[0]!.isClosed).toBe(true)
    expect(values[0]!.changeCallbacks.size).toBe(0)
  })

  it('gives the query the error its value closed with', async () => {
    client = new QueryClient()
    const { call, values } = telefunction()
    const observer = new QueryObserver(client, { queryKey: ['todos'], queryFn: watch(call), staleTime: Infinity })
    const stop = observer.subscribe(() => {})
    await vi.waitFor(() => expect(values).toHaveLength(1))
    const abort = Abort('no longer allowed')
    void values[0]!.end(abort)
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
    await vi.waitFor(() => expect(observer.getCurrentResult().error?.message).toContain('[Wrong Usage]'))
    stop()
    client.clear()
    client = new QueryClient({ defaultOptions: { queries: { staleTime: 'static' } } })
    await expect(client.fetchQuery({ queryKey: ['todos'], queryFn: watch(call) })).rejects.toThrow('[Wrong Usage]')
    expect(values).toHaveLength(0)
  })

  it('keys a query by the hash its client makes with its queryKeyHashFn', async () => {
    const queryKeyHashFn = (key: unknown) => JSON.stringify(key, (_, v) => (typeof v === 'bigint' ? String(v) : v))
    client = new QueryClient({ defaultOptions: { queries: { queryKeyHashFn } } })
    const { call, values } = telefunction()
    expect(await client.fetchQuery({ queryKey: ['todo', 1n], queryFn: watch(call) })).toBe(1)
    await bound()
    client.clear()
    expect(values[0]!.isClosed).toBe(true)
  })
  it('sets the data of each query sharing one queryKey array, and closes the value of each as it leaves the cache', async () => {
    client = new QueryClient()
    const queryKey = ['todos']
    const a = telefunction()
    const b = telefunction()
    await client.fetchQuery({ queryKey, queryHash: 'a', queryFn: watch(a.call), staleTime: Infinity })
    await client.fetchQuery({ queryKey, queryHash: 'b', queryFn: watch(b.call), staleTime: Infinity })
    await bound()
    const cache = client.getQueryCache()
    b.values[0]!.change(7)
    await vi.waitFor(() => expect(cache.get('b')?.state.data).toBe(7))
    a.values[0]!.change(8)
    await vi.waitFor(() => expect(cache.get('a')?.state.data).toBe(8))
    expect(cache.get('b')?.state.data).toBe(7)
    cache.remove(cache.get('a')!)
    expect([a.values[0]!.isClosed, b.values[0]!.isClosed]).toEqual([true, false])
    cache.remove(cache.get('b')!)
    expect(b.values[0]!.isClosed).toBe(true)
  })

  it('keeps the error its value closed with while a refetch was being persisted, once the refetch is cancelled', async () => {
    client = new QueryClient()
    const { call, values } = telefunction()
    const saves: (() => void)[] = []
    const observer = new QueryObserver(client, {
      queryKey: ['todos'],
      queryFn: watch(call),
      staleTime: Number.POSITIVE_INFINITY,
      persister: async (queryFn, context) => {
        const data = await queryFn(context)
        await new Promise<void>((resolve) => saves.push(resolve))
        return data
      },
    })
    const stop = observer.subscribe(() => {})
    await vi.waitFor(() => expect(saves).toHaveLength(1))
    saves[0]!()
    await vi.waitFor(() => expect(observer.getCurrentResult().data).toBe(1))
    void observer.refetch()
    await vi.waitFor(() => expect(saves).toHaveLength(2))
    const abort = Abort('no longer allowed')
    void values[0]!.end(abort)
    stop()
    saves[1]!()
    await vi.waitFor(() => expect(values[1]!.isClosed).toBe(true))
    await new Promise((resolve) => setTimeout(resolve, 0))
    expect(client.getQueryState(['todos'])?.status).toBe('error')
    expect(client.getQueryState(['todos'])?.error).toBe(abort)
  })

  it('keeps its value when a refetch is cancelled while it is being persisted', async () => {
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
    saves[0]!()
    await vi.waitFor(() => expect(observer.getCurrentResult().data).toBe(1))
    void observer.refetch()
    await vi.waitFor(() => expect(saves).toHaveLength(2))
    // Its last observer leaves: TanStack Query cancels the refetch.
    stop()
    saves[1]!()
    await vi.waitFor(() => expect(values[1]!.isClosed).toBe(true))
    expect(values[0]!.isClosed).toBe(false)
    values[0]!.change(7)
    const remounted = new QueryObserver(client, options)
    const stopRemounted = remounted.subscribe(() => {})
    await vi.waitFor(() => expect(remounted.getCurrentResult().data).toBe(7))
    expect(remounted.getCurrentResult().status).toBe('success')
    expect(values).toHaveLength(2)
    stopRemounted()
  })
})
