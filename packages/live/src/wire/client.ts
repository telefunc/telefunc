// The client half of the wire: a `Live` arrives as its snapshot plus the channel saying when it went stale. Given an
// `onChange()` callback, it calls its telefunction again each time it does; given an `onStale()` callback, it calls that.
// Registered by importing `@telefunc/live/wire`, which telefunc does in the browser for every `.telefunc` file: a
// response carrying a `Live` can't arrive before it.

import { Abort, NetworkError, config } from 'telefunc/client'
import type { ClientReviverContext, ReviverType, TypeContract } from 'telefunc/client'
import { isObject, Listeners } from 'telefunc/__internal'
import { assertUsage, usageError } from '../util/assert.js'
import { firstAnswer, ON_RECONNECT } from '../live/firstAnswer.js'
import { callOnce, Closing, runCallback, type Live, type LiveCloseCallback } from '../live/live.js'
import { Refetcher, RETRY_MAX_MS } from '../live/refetcher.js'
import { EXTENSION_NAME, LIVE_PREFIX } from './shared.js'

type LiveContract = TypeContract<unknown, unknown, { data: unknown; channelId: string }>
type StaleChannel = ReturnType<ClientReviverContext['createChannel']>
type CallAgain = ClientReviverContext['callAgain']

/** Hands a `Live` that a call again returned over to the `Live` that made the call. */
const ABSORB = Symbol.for('@telefunc/live/absorb')

const liveReviver: ReviverType<LiveContract, ClientReviverContext> = {
  prefix: LIVE_PREFIX,
  revive({ data, channelId }, context) {
    assertUsage(context.callAgain, 'Update `telefunc`: this version of `@telefunc/live` needs a newer one.')
    const live = new ClientLive(data, context.createChannel<never, undefined>({ channelId }), context.callAgain)
    return {
      value: live,
      close: async () => {
        await live.close()
      },
      abort: (abortError) => live.abort(abortError),
      onEnd: (forget) => {
        live.forget = forget
      },
    }
  },
}

/** A `Live` in the browser. Once it has an `onChange()` callback, each time the server says its value went stale, it
 *  calls its telefunction again (one call at a time, see `Refetcher`), takes over the `Live` that call returned, and
 *  calls its `onChange()` callbacks. With an `onStale()` callback instead, it calls that callback, and fetches nothing. */
class ClientLive<T> implements Live<T> {
  private value: T
  private channel: StaleChannel
  /** Aborting it removes this `Live`'s listeners from `channel`. */
  private listening: AbortController
  private readonly callAgain: CallAgain
  /** Its first refetch window starts as the client creates this `Live`. */
  private readonly refetcher = new Refetcher(() => this.refetch())
  /** Aborts the running refetch. */
  private refetching: AbortController | undefined
  /** Whether the server said the value went stale: the `Live` taking this one over, or its first `onChange()`
   *  callback, fetches it again then. */
  private hadStale = false
  /** Which of `onChange()` and `onStale()` it was given callbacks with: `undefined` before either. */
  private mode: 'change' | 'stale' | undefined
  private readonly changeCallbacks = new Listeners<() => void>()
  private staleCallbacks = new Listeners<() => void>()
  private readonly closing = new Closing()
  /** Makes telefunc forget this value, which no longer needs closing once it closed or was taken over. */
  forget = () => {}

  constructor(value: T, channel: StaleChannel, callAgain: CallAgain) {
    this.value = value
    this.channel = channel
    this.listening = this.listen(channel)
    this.callAgain = callAgain
  }

  get data(): T {
    return this.value
  }

  get isClosed(): boolean {
    return this.closing.isClosed
  }

  get closed(): Promise<Error | null> {
    return this.closing.closed
  }

  onChange = (callback: () => void, opts?: { signal?: AbortSignal }): (() => void) => {
    assertUsage(this.mode !== 'stale', 'Use either `onChange()` or `onStale()` on a `Live`, not both.')
    // Before choosing the mode: a callback that is never added doesn't make it fetch again.
    if (this.isClosed || opts?.signal?.aborted) return () => {}
    if (this.mode === undefined) {
      this.mode = 'change'
      // It went stale before anyone asked for its changes.
      if (this.hadStale) this.refetcher.stale()
    }
    return this.changeCallbacks.add(callback, opts)
  }

  onStale = (callback: () => void, opts?: { signal?: AbortSignal }): (() => void) => {
    assertUsage(this.mode !== 'change', 'Use either `onChange()` or `onStale()` on a `Live`, not both.')
    if (this.isClosed || opts?.signal?.aborted) return () => {}
    this.mode = 'stale'
    if (!this.hadStale) return this.staleCallbacks.add(callback, opts)
    // It went stale already: the callback is called once, after the caller got what removes it.
    let isRemoved = false
    queueMicrotask(() => {
      if (isRemoved || opts?.signal?.aborted || this.isClosed) return
      void runCallback(callback)
    })
    return () => {
      isRemoved = true
    }
  }

  onClose = (callback: LiveCloseCallback, opts?: { signal?: AbortSignal }): (() => void) =>
    this.closing.onClose(callback, opts)

  close = (): Promise<Error | null> => this.end(null, (channel) => channel.close())

  /** The call that returned it was aborted: `abort()` of `telefunc/client`, or its `signal`. */
  abort(abortError: Error & { abortValue: unknown }): void {
    void this.end(abortError, (channel) => channel.abort(abortError.abortValue, abortError.message))
  }

  [ABSORB](): { data: unknown; channel: StaleChannel; hadStale: boolean } {
    this.stop()
    void this.closing.close(null)
    return { data: this.value, channel: this.channel, hadStale: this.hadStale }
  }

  [ON_RECONNECT](callback: () => void, opts: { signal: AbortSignal }): void {
    this.channel.onReconnect(callback, opts)
  }

  private end(err: Error | null, endChannel: (channel: StaleChannel) => unknown): Promise<Error | null> {
    if (this.isClosed) return this.closed
    this.stop()
    void endChannel(this.channel)
    this.changeCallbacks.clear()
    this.staleCallbacks.clear()
    return this.closing.close(err)
  }

  /** Stops all this `Live` does on its own. */
  private stop(): void {
    this.refetcher.stop()
    this.refetching?.abort()
    this.listening.abort()
    this.forget()
  }

  private listen(channel: StaleChannel): AbortController {
    const listening = new AbortController()
    const { signal } = listening
    channel.listen(() => this.stale(), { signal })
    let opened = false
    channel.onOpen(
      () => {
        opened = true
      },
      { signal },
    )
    channel.onClose((err) => this.onChannelClose(err, opened, signal), { signal })
    channel.onReconnect(() => this.refetcher.reconnected(), { signal })
    return listening
  }

  private stale(): void {
    this.hadStale = true
    if (this.mode === 'change') return this.refetcher.stale()
    // Each is called once: `onStale()` calls the ones given from now on itself.
    const callbacks = this.staleCallbacks
    this.staleCallbacks = new Listeners()
    callOnce(callbacks)
  }

  /** The server closed the channel, or the page lost it: calling the telefunction again opens a new one. */
  private onChannelClose(err: Error | null, opened: boolean, listening: AbortSignal): void {
    if (err instanceof Abort) {
      void this.end(err, (channel) => channel.close())
      return
    }
    if (opened) return this.stale()
    // Where only channels fail, as once a deploy removed their code, the next one would likely end at once too.
    const waiting = setTimeout(() => this.stale(), RETRY_MAX_MS)
    listening.addEventListener('abort', () => clearTimeout(waiting), { once: true })
  }

  private async refetch(): Promise<void> {
    const refetching = new AbortController()
    this.refetching = refetching
    let returned: unknown
    try {
      const call = (signal: AbortSignal) => this.callAgain({ signal })
      returned = await firstAnswer(call, { live: this, signal: refetching.signal })
    } catch (err) {
      // Aborted by `close()`.
      if (this.isClosed) return
      // Another copy of telefunc's error too.
      if (err instanceof NetworkError) return this.refetcher.unreachable()
      void this.end(err instanceof Error ? err : new Error(String(err)), (channel) => channel.close())
      return
    } finally {
      this.refetching = undefined
    }
    // Closed as the call returned: aborting `refetching` closed what it returned.
    if (this.isClosed) return
    if (!isClientLive(returned)) {
      const err = usageError('A telefunction that returns a `Live` must return one from each call.')
      void this.end(err, (channel) => channel.close())
      return
    }
    const { data, channel, hadStale } = returned[ABSORB]()
    const previous = this.channel
    this.listening.abort()
    this.listening = this.listen(channel)
    this.channel = channel
    void previous.close()
    this.value = data as T
    // It went stale again before this `Live` took it over.
    if (hadStale) this.refetcher.stale()
    for (const { listener } of this.changeCallbacks.list()) if (listener) void runCallback(listener)
  }
}

function isClientLive(value: unknown): value is ClientLive<unknown> {
  return isObject(value) && ABSORB in value
}

if (!config.extensions.some((extension) => extension.name === EXTENSION_NAME))
  config.extensions.push({
    name: EXTENSION_NAME,
    responseTypes: [liveReviver],
  })
