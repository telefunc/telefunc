// A real QueryClient runs the adapter; the telefunction is a stand-in returning a `Live` that changes as one in the
// browser does once it fetched itself again.

import { QueryClient, QueryObserver } from '@tanstack/query-core'
import { Abort } from 'telefunc/client'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import type { Live, LiveCloseCallback } from './live.js'
import { watch } from './tanstack-query.js'

class StandInLive implements Live<number> {
  data: number
  isClosed = false
  readonly closed: Promise<Error | null>
  readonly changeCallbacks = new Set<() => void>()
  readonly closeCallbacks = new Set<LiveCloseCallback>()
  private resolveClosed!: (err: Error | null) => void
  constructor(data: number) {
    this.data = data
    this.closed = new Promise((resolve) => (this.resolveClosed = resolve))
  }
  onChange = (callback: () => void, opts?: { signal?: AbortSignal }) => add(this.changeCallbacks, callback, opts)
  onClose = (callback: LiveCloseCallback, opts?: { signal?: AbortSignal }) => add(this.closeCallbacks, callback, opts)
  close = () => this.end(null)
  /** It fetched itself again. */
  change(data: number) {
    this.data = data
    for (const callback of [...this.changeCallbacks]) callback()
  }
  end(err: Error | null) {
    if (!this.isClosed) {
      this.isClosed = true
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
    client.clear()
    expect(values[0]!.isClosed).toBe(true)
  })
})
