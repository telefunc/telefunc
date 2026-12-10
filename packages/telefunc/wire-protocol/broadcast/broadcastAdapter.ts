export { getBroadcastAdapter, installBroadcastAdapter, _resetBroadcastAdapterForTesting, DefaultBroadcastAdapter }
export type {
  BroadcastAdapter,
  BroadcastTransport,
  BroadcastUnsubscribe,
  Listening,
  BroadcastPublishResult,
  BroadcastOnMessage,
  BroadcastBinaryOnMessage,
  BroadcastDelivery,
}

import { getGlobalObject } from '../../utils/getGlobalObject.js'
import { Fifo } from '../../utils/Fifo.js'
import { utf8ByteLength } from '../../utils/utf8ByteLength.js'
import { CHANNEL_HOLD_MAX_BYTES } from '../constants.js'
import { ChannelOverflowError } from '../channel/channelErrors.js'
import { Outcome } from '../channel/channel.js'
import { channelMemory, type PublishBody } from '../channel/server/channelMemory.js'
import { restoreContext } from '../../node/server/context/context.js'
import type { WirePublishInfo } from '../wire/publishInfo.js'

/** Transport-level publish result. */
type BroadcastPublishResult = WirePublishInfo & { meta?: Record<string, unknown> }

/** Callback for delivering a broadcast message to a subscriber. */
type BroadcastOnMessage = OnMessage<string>

type BroadcastBinaryOnMessage = OnMessage<Uint8Array>

/** `taken`, on a subscriber with listeners of its own: what delivers a publish to the listeners it has now, for a publish
 *  that waits to be delivered (`queueInMemory`). */
type OnMessage<T> = Deliver<T> & {
  taken?: () => Deliver<T>
}

type Deliver<T> = (data: T, info: WirePublishInfo, delivery?: BroadcastDelivery) => void

/** The encoded body shared by the subscribers reached in one dispatch. */
type BroadcastDelivery = { body: PublishBody | undefined }

/** What starting to listen returns: a function that stops listening, where the listener is in effect from the moment it
 *  is returned; else that function as `unsubscribe`, with `opened`, which resolves once the backend registered the
 *  listener (on an eventually consistent backend, other locations see it as it propagates), and rejects where the
 *  backend gives the subscription up. */
type BroadcastUnsubscribe = (() => void) | { unsubscribe: () => void; opened: Promise<void> }

/** A `BroadcastUnsubscribe` in one form: `opened` is undefined where the listener is in effect already, else the one
 *  outcome of its key's subscription of that kind, which every subscriber of the kind to the key shares here. */
type Listening = {
  unsubscribe: () => void
  opened: Outcome | undefined
}

type QueuedPublish = { size: number; depth: number; deliver: () => void }

/** A message the transport delivered while a key's first subscriber was added, waiting to be delivered. */
type EarlyMessage<T> = {
  payload: T
  info: WirePublishInfo
  size: number
  depth: number
  targets: { target: OnMessage<T>; deliver: Deliver<T> }[] | undefined
}

/** `wireRequest`: the request that opened the wire a subscribing page's messages go out on, where one did. */
type BroadcastAdapter = {
  subscribe(key: string, onMessage: BroadcastOnMessage, wireRequest?: Request): Listening
  publish(key: string, serialized: string): BroadcastPublishResult | Promise<BroadcastPublishResult>
  subscribeBinary(key: string, onMessage: BroadcastBinaryOnMessage, wireRequest?: Request): Listening
  publishBinary(key: string, data: Uint8Array): BroadcastPublishResult | Promise<BroadcastPublishResult>
  /** Where a process runs several objects that can't write to each other's pages, the one a subscriber's page is on. */
  ownerOf?(wireRequest: Request | undefined): string
}

/**
 * Minimal interface for a broadcast transport backend.
 *
 * Implement these 4 methods to get a full BroadcastAdapter via `new DefaultBroadcastAdapter(transport)`.
 * Subscriber multiplexing and lifecycle are handled for you.
 */
type BroadcastTransport = {
  /** Send a text message. Must return the assigned seq and timestamp. */
  send(key: string, payload: string): { seq: number; timestamp: number } | Promise<{ seq: number; timestamp: number }>
  /** Listen for text messages on a key. Called at most once per key. Return an unsubscribe function, or, where the
   *  listener misses publishes until your broker confirms it, `{ unsubscribe, opened }`. */
  listen(
    key: string,
    onMessage: (payload: string, info: { seq: number; timestamp: number }) => void,
  ): BroadcastUnsubscribe
  /** Send a binary message. Must return the assigned seq and timestamp. */
  sendBinary(
    key: string,
    payload: Uint8Array,
  ): { seq: number; timestamp: number } | Promise<{ seq: number; timestamp: number }>
  /** As `listen()`, for binary messages. */
  listenBinary(
    key: string,
    onMessage: (payload: Uint8Array, info: { seq: number; timestamp: number }) => void,
  ): BroadcastUnsubscribe
}

/** How deep publishes in answer to answers may go, in memory or as a key's first subscriber is added. */
const MAX_ANSWER_DEPTH = 10_000

// ---------------------------------------------------------------------------
// Default adapter — subscriber multiplexer + in-memory fallback
// ---------------------------------------------------------------------------

class DefaultBroadcastAdapter implements BroadcastAdapter {
  private readonly transport: BroadcastTransport | null
  private readonly subscriptions = new Map<string, Set<BroadcastOnMessage>>()
  private readonly binarySubscriptions = new Map<string, Set<BroadcastBinaryOnMessage>>()
  /** The transport's one listener of each key, which its subscribers share. */
  private readonly transportUnsubs = new Map<string, Listening>()
  private readonly transportBinaryUnsubs = new Map<string, Listening>()
  /** Per-key seq counter for in-memory mode, while the key has a subscriber. */
  private readonly keySeqs = new Map<string, number>()
  /** The highest seq issued on any key: a key without a counter goes on above it. */
  private highestSeq = 0
  /** In-memory publishes from listeners, waiting for the ones before them, in publish order. */
  private readonly queued = new Fifo<QueuedPublish>()
  /** What `queued` holds: at most `CHANNEL_HOLD_MAX_BYTES`, or one message whatever its size. */
  private queuedBytes = 0
  private delivering = false
  /** In-memory deliveries run one at a time, including those taken from the queue. */
  private readonly inMemoryDelivery: BroadcastDelivery = { body: undefined }
  /** How many answers deep the publish being delivered is: 0 for one from outside a listener. */
  private depth = 0

  constructor(transport?: BroadcastTransport) {
    this.transport = transport ?? null
  }

  subscribe(key: string, onMessage: BroadcastOnMessage): Listening {
    return this.register(this.subscriptions, this.transportUnsubs, key, onMessage, (transport, deliver) =>
      transport.listen(key, deliver),
    )
  }

  publish(key: string, serialized: string): BroadcastPublishResult | Promise<BroadcastPublishResult> {
    if (this.transport) return this.transport.send(key, serialized)
    return this.publishInMemory(this.subscriptions, key, serialized)
  }

  subscribeBinary(key: string, onMessage: BroadcastBinaryOnMessage): Listening {
    return this.register(this.binarySubscriptions, this.transportBinaryUnsubs, key, onMessage, (transport, deliver) =>
      transport.listenBinary(key, deliver),
    )
  }

  publishBinary(key: string, data: Uint8Array): BroadcastPublishResult | Promise<BroadcastPublishResult> {
    if (this.transport) return this.transport.sendBinary(key, data)
    return this.publishInMemory(this.binarySubscriptions, key, data)
  }

  /** Adds `onMessage` to `key`'s subscribers of one kind, and has the transport listen on `key` for the first. */
  private register<T extends string | Uint8Array>(
    subscriptions: Map<string, Set<OnMessage<T>>>,
    listenings: Map<string, Listening>,
    key: string,
    onMessage: OnMessage<T>,
    listen: (
      transport: BroadcastTransport,
      deliver: (payload: T, info: WirePublishInfo) => void,
    ) => BroadcastUnsubscribe,
  ): Listening {
    // The transport listens before the subscriber is added, so a listen() that throws leaves nothing registered. What it
    // delivers waits, in order, until the subscriber is added and has had the messages before it.
    const transport = this.transport
    let listening = transport ? listenings.get(key) : undefined
    let early: Fifo<EarlyMessage<T>> | undefined
    let earlyBytes = 0
    let earlyFailure: ChannelOverflowError | undefined
    /** Whether `early` is being delivered, and how many answers deep the message being delivered is. */
    let draining = false
    let earlyDepth = 0
    if (transport && !listening) {
      early = new Fifo()
      // A connection the transport opens here would otherwise carry this request's context into every later delivery.
      const started = listeningOf(
        restoreContext(null, () =>
          listen(transport, (payload, info) => {
            if (!early) return this.deliverTo(subscriptions.get(key), payload, info)
            if (earlyFailure) return
            if (draining && earlyDepth === MAX_ANSWER_DEPTH) {
              earlyFailure = endlessAnswersError()
              early = new Fifo()
              return
            }
            const size = channelMemory.heldFrameBytes(
              typeof payload === 'string' ? utf8ByteLength(payload) : payload.byteLength,
            )
            // One message alone goes through whatever its size.
            if (earlyBytes > 0 && earlyBytes + size > CHANNEL_HOLD_MAX_BYTES) {
              earlyFailure = earlyOverflowError()
              early = new Fifo()
              return
            }
            earlyBytes += size
            // The transport may reuse its buffer or info object once onMessage returns.
            early.push({
              payload: typeof payload === 'string' ? payload : (new Uint8Array(payload) as T),
              info: { seq: info.seq, timestamp: info.timestamp },
              size,
              depth: draining ? earlyDepth + 1 : 0,
              // A publish made while the messages before it are delivered goes to the subscribers there were when it came.
              targets: draining
                ? [...(subscriptions.get(key) ?? [])].map((target) => ({ target, deliver: target.taken?.() ?? target }))
                : undefined,
            })
          }),
        ),
      )
      if (earlyFailure) {
        early = undefined
        started.unsubscribe()
        throw earlyFailure
      }
      listening = started
      listenings.set(key, listening)
    }

    const subs = subscriptions.get(key) ?? new Set<OnMessage<T>>()
    subscriptions.set(key, subs)
    subs.add(onMessage)
    const unsubscribe = () => {
      if (!subs.delete(onMessage) || subs.size > 0) return
      subscriptions.delete(key)
      this.releaseUnsub(listenings, key)
      this.releaseSeq(key)
    }
    if (early) {
      draining = true
      // What listen() delivered before it returned goes only to this subscriber, and to the listeners it has now.
      const initialTargets = [{ target: onMessage, deliver: onMessage.taken?.() ?? onMessage }]
      try {
        for (let item = early.shift(); item !== undefined; item = early.shift()) {
          earlyBytes -= item.size
          earlyDepth = item.depth
          const current = subscriptions.get(key)
          this.deliverTo(stillSubscribed(item.targets ?? initialTargets, current), item.payload, item.info)
          if (earlyFailure) throw earlyFailure
        }
      } catch (err) {
        unsubscribe()
        throw err
      } finally {
        early = undefined
      }
    }
    return { unsubscribe, opened: listening?.opened }
  }

  // ── In-memory ──

  private publishInMemory<T extends string | Uint8Array>(
    subs: Map<string, Set<OnMessage<T>>>,
    key: string,
    data: T,
  ): BroadcastPublishResult | Promise<BroadcastPublishResult> {
    // A publish from a listener reaches subscribers after the message it answers.
    if (this.delivering) return this.queueInMemory(subs, key, data)
    this.delivering = true
    try {
      return this.deliverInMemory(subs.get(key), data, this.takeInfo(key))
    } finally {
      this.deliverQueued()
      this.delivering = false
    }
  }

  /** Delivers what listeners published in answer, and what they publish in answer to that, in order. */
  private deliverQueued(): void {
    for (let publish = this.queued.shift(); publish !== undefined; publish = this.queued.shift()) {
      this.queuedBytes -= publish.size
      this.depth = publish.depth
      publish.deliver()
    }
    this.depth = 0
  }

  private queueInMemory<T extends string | Uint8Array>(
    subs: Map<string, Set<OnMessage<T>>>,
    key: string,
    data: T,
  ): Promise<BroadcastPublishResult> {
    if (this.depth === MAX_ANSWER_DEPTH) return Promise.reject(endlessAnswersError())
    const isText = typeof data === 'string'
    const size = channelMemory.heldFrameBytes(isText ? utf8ByteLength(data) : data.byteLength)
    // One message alone goes through whatever its size.
    if (this.queuedBytes > 0 && this.queuedBytes + size > CHANNEL_HOLD_MAX_BYTES) {
      return Promise.reject(
        new ChannelOverflowError(
          `Publish rejected: publishes waiting to be delivered exceeded ${CHANNEL_HOLD_MAX_BYTES} bytes; publish less from the listener`,
        ),
      )
    }
    this.queuedBytes += size
    // The caller may reuse or transfer its buffer once the publish returns.
    const queuedData = isText ? data : (new Uint8Array(data as Uint8Array) as T)
    // Who gets it and its place in the key's order are the publish's: a subscriber that comes while it waits gets what is
    // published after it, and so does a listener a subscriber adds meanwhile.
    const publishedTo = [...(subs.get(key) ?? [])].map((target) => ({ target, deliver: target.taken?.() ?? target }))
    const info = this.takeInfo(key)
    return new Promise((resolve, reject) => {
      const deliver = () => {
        try {
          resolve(this.deliverInMemory(stillSubscribed(publishedTo, subs.get(key)), queuedData, info))
        } catch (err) {
          reject(err)
        }
      }
      this.queued.push({ size, depth: this.depth + 1, deliver })
    })
  }

  private deliverInMemory<T>(
    targets: Iterable<Deliver<T>> | undefined,
    data: T,
    info: WirePublishInfo,
  ): BroadcastPublishResult {
    let delivered = 0
    if (targets) {
      const delivery = this.inMemoryDelivery
      try {
        // Subscribers never run in the context of the request that publishes.
        restoreContext(null, () => {
          for (const onMessage of targets) {
            delivered++
            onMessage(data, info, delivery)
          }
        })
      } finally {
        delivery.body = undefined
      }
    }
    return { ...info, meta: { delivered, transport: 'in-memory' } }
  }

  /** The `seq` and `timestamp` of a publish to `key` made now. */
  private takeInfo(key: string): WirePublishInfo {
    const seq = (this.keySeqs.get(key) ?? this.highestSeq) + 1
    if (seq > this.highestSeq) this.highestSeq = seq
    if (this.subscriptions.has(key) || this.binarySubscriptions.has(key)) this.keySeqs.set(key, seq)
    return { seq, timestamp: Date.now() }
  }

  // ── Shared ──

  private deliverTo<T>(targets: Iterable<Deliver<T>> | undefined, data: T, info: WirePublishInfo): void {
    if (!targets) return
    const delivery: BroadcastDelivery = { body: undefined }
    // Subscribers never run in the context of the code that opened the transport's connection.
    restoreContext(null, () => {
      for (const onMessage of targets) onMessage(data, info, delivery)
    })
  }

  private releaseSeq(key: string): void {
    if (!this.subscriptions.has(key) && !this.binarySubscriptions.has(key)) {
      this.keySeqs.delete(key)
    }
  }

  private releaseUnsub(map: Map<string, Listening>, key: string): void {
    const listening = map.get(key)
    if (!listening) return
    map.delete(key)
    listening.unsubscribe()
  }
}

/** The transport's one listener of a key, in the one form of either `BroadcastUnsubscribe`: its `opened` is observed here
 *  once, for every subscriber of the key, so its first outcome is known to each, read or not. */
function listeningOf(started: BroadcastUnsubscribe): Listening {
  if (typeof started === 'function') return { unsubscribe: started, opened: undefined }
  const opened = new Outcome()
  void opened.follow(started.opened)
  return { unsubscribe: started.unsubscribe, opened }
}

/** Each of `targets` that `subs` still holds when its turn comes: one that left while the publish waited, or during its
 *  delivery, gets none. */
function* stillSubscribed<T, D>(publishedTo: { target: T; deliver: D }[], subs: Set<T> | undefined): Generator<D> {
  for (const { target, deliver } of publishedTo) if (subs?.has(target)) yield deliver
}

function earlyOverflowError(): ChannelOverflowError {
  return new ChannelOverflowError(
    `Subscribe rejected: messages the broadcast transport delivered while the subscription started exceeded ${CHANNEL_HOLD_MAX_BYTES} bytes; deliver less from listen()`,
  )
}

function endlessAnswersError(): ChannelOverflowError {
  return new ChannelOverflowError(
    `Publish rejected: listeners published in answer to each other's answers ${MAX_ANSWER_DEPTH} deep, past Telefunc's limit on nested publishes. A listener that publishes on the key it listens to should skip the messages it published itself.`,
  )
}

// ---------------------------------------------------------------------------
// Global adapter state
// ---------------------------------------------------------------------------

const globalObject = getGlobalObject<{
  adapter: BroadcastAdapter
  installed: boolean
}>('wire-protocol/broadcast/broadcastAdapter.ts', () => ({
  adapter: new DefaultBroadcastAdapter(),
  installed: false,
}))

function getBroadcastAdapter(): BroadcastAdapter {
  return globalObject.adapter
}

/** Per-isolate singleton. The factory runs once: the first caller installs the
 *  adapter, subsequent callers receive the already-installed one. This handles
 *  Vite HMR reloads and bundler quirks that evaluate the user's entry
 *  module more than once in the same isolate. Returns the installed instance so the caller
 *  can keep using the canonical reference. */
function installBroadcastAdapter<T extends BroadcastAdapter>(factory: () => T): T {
  if (!globalObject.installed) {
    globalObject.adapter = factory()
    globalObject.installed = true
  }
  return globalObject.adapter as T
}

/** @internal — test-only escape hatch. */
function _resetBroadcastAdapterForTesting(adapter: BroadcastAdapter): void {
  globalObject.adapter = adapter
  globalObject.installed = true
}
