export { Listeners }
export type { Registration }

import { assert } from './assert.js'
import { untether } from './wrapProxy.js'

/** One `add()`: its `listener` is null once it is removed. */
type Registration<T> = { readonly listener: T | null }
/** Holds its own removal, so what `wrapProxy()` tethers to that lives until the listener is removed. */
type Entry<T> = { listener: T | null; remove: () => boolean }

/** Listeners in the order they were added, each added and removed in O(1). A dispatch reaches the ones registered when
 *  it began, minus the ones removed since: it walks `list()`, which a change replaces and never mutates, and skips a
 *  registration whose `listener` is null. */
class Listeners<T> {
  private registrations: Set<Entry<T>> | null = null
  private snapshot: readonly Registration<T>[] | undefined = NO_LISTENERS

  get size(): number {
    return this.registrations?.size ?? 0
  }

  /** Returns the registration's removal, which reports whether it was still registered. */
  add(
    listener: T,
    {
      signal,
      onRemove,
    }: {
      signal?: AbortSignal
      onRemove?: () => void
    } = {},
  ): () => boolean {
    if (signal?.aborted) return () => false
    const registrations = (this.registrations ??= new Set())
    const remove = () => {
      if (!registrations.delete(registration)) return false
      registration.listener = null
      this.snapshot = undefined
      signal?.removeEventListener('abort', remove)
      untether(remove) // the app may keep it
      onRemove?.()
      return true
    }
    const registration: Entry<T> = { listener, remove }
    registrations.add(registration)
    this.snapshot = undefined
    if (signal) {
      signal.addEventListener('abort', remove, { once: true })
    }
    return remove
  }

  clear(): void {
    for (const { remove } of this.registrations ?? []) remove()
    this.snapshot = NO_LISTENERS
  }

  list(): readonly Registration<T>[] {
    if (this.snapshot !== undefined) return this.snapshot
    // Only a change of `registrations` clears the snapshot.
    assert(this.registrations !== null)
    return (this.snapshot = [...this.registrations.values()])
  }
}

const NO_LISTENERS: readonly never[] = []
