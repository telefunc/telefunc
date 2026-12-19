export { Broadcast, BroadcastChannel, ServerBroadcast }

import type {
  ChannelData,
  ChannelPublishAck,
  BroadcastBinaryListener,
  BroadcastListener,
  BroadcastListenerByKind,
  BroadcastListeners,
  BroadcastPublishOptions,
  ChannelCloseCallback,
  ChannelCloseOptions,
  ChannelCloseResult,
  ChannelPublishInfo,
} from '../channel.js'
import type { TELEFUNC_SHIELDS } from '../../../node/shared/transformer/generateShield/shieldKey.js'
import { Outcome, neverOpened, stringifyValue, unsubscribeOf, type Unsubscribe } from '../channel.js'
import { handleCallbackBug } from '../../../node/server/runTelefunc/validateTelefunctionError.js'
import { broadcastMessages } from '../channelMessages.js'
import { binaryData, binaryPayload, isLossy, textPayload } from '../broadcastPayload.js'
import { ServerBroadcastEnd, type BroadcastEndOwner } from './ServerBroadcastEnd.js'
import { assertFitsPage, passesPage } from './ServerChannel.js'
import type { ShieldValidator } from '../../../node/server/shield.js'
import { ShieldValidationError } from '../../../shared/ShieldValidationError.js'
import type { BroadcastPayload, BroadcastRoute } from '../../backend/driver.js'
import type { OrderingInfo } from '../../backend/driverOrdering.js'
import { followBroadcastPlane, getBroadcastPlane, unfollowBroadcastPlane } from '../../backend/install.js'
import type { BackendSubscription } from '../../backend/SharedSubscriptions.js'
import { parse } from '@brillout/json-serializer/parse'
import { hasProp } from '../../../utils/hasProp.js'
import { assertUsage } from '../../../utils/assert.js'
import { getGlobalObject } from '../../../utils/getGlobalObject.js'
import { MemoryAccount, PublishBody } from './channelMemory.js'
import { isPromise } from '../../../utils/isPromise.js'
import { utf8ByteLength } from '../../../utils/utf8ByteLength.js'
import { markHandled } from '../../../utils/markHandled.js'
import { Listeners } from '../../../utils/Listeners.js'
import type { WirePublishInfo } from '../../wire/publishInfo.js'
import { PUBLISH_BINARY_FRAME_OVERHEAD_BYTES, PUBLISH_FRAME_OVERHEAD_MAX_BYTES } from '../../wire/frame.js'

import { EVERY_STREAM } from '../ownStream.js'
import type { BroadcastKind } from '../../wire/payloads.js'
import { assertIsNotBrowser } from '../../../utils/assertIsNotBrowser.js'
import { Abort } from '../../../node/server/Abort.js'
import { withoutContext } from '../../../node/server/context/getContext.js'
import { invokeChannelListeners } from '../../../node/server/context/invokeWithoutContext.js'
assertIsNotBrowser()

const SERVER_BROADCAST_BRAND: unique symbol = Symbol.for('ServerBroadcast')

class ServerBroadcast<T = unknown> implements BroadcastEndOwner {
  readonly [SERVER_BROADCAST_BRAND] = true
  /** @see ChannelShield in ../channel/channel.ts — broadcast only validates incoming
   *  publishes from clients (the `data` direction). The `ack` slot is unused: publish
   *  receipts are server-generated, not client-supplied. */
  declare readonly [TELEFUNC_SHIELDS]: {
    data: ChannelData<T>
    ack: unknown
  }
  readonly key: string
  /** @internal Its channel to the page it is returned to. */
  readonly _end: ServerBroadcastEnd
  /** @internal The `data` shield each publish from its page passes; set by values/server/response/broadcast.ts. */
  _publishShield: ShieldValidator | undefined

  private readonly subscribers: BroadcastListeners<T> = { text: new Listeners(), binary: new Listeners() }
  /** Where a listener's error goes: its `Abort` aborts the channel, so the listeners after it get nothing. */
  private readonly onListenerError = (err: unknown): boolean => this._end._handleCallbackError(err)
  private readonly routes: { [Kind in BroadcastKind]: RouteSubscription<Kind> }
  private readonly peerSubscriptions: Record<BroadcastKind, boolean> = { text: false, binary: false }
  /** Local subscribers waiting for each kind to take effect. */
  private readonly waiting: Record<BroadcastKind, Set<Outcome>> = { text: new Set(), binary: new Set() }
  /** The stream of each kind's lossy publishes: a text message doesn't take a binary one's place. */
  private readonly streams: Record<BroadcastKind, string>

  constructor(opts: BroadcastChannelOptions) {
    const { key } = opts
    assertBroadcastKey(key)
    this.key = key
    this.streams = { text: `text:${key}`, binary: `binary:${key}` }
    this._end = new ServerBroadcastEnd()
    this._end.setOwner(this)
    this.routes = {
      text: new RouteSubscription({
        route: { key: this.key, kind: 'text' },
        receiver: (payload, rawInfo) => this.deliverBroadcastMessage(payload, rawInfo),
        onReady: () => settleAll(this.waiting.text, true),
        onFailed: (err) => this.subscriptionFailed('text', err),
      }),
      binary: new RouteSubscription({
        route: { key: this.key, kind: 'binary' },
        receiver: (payload, rawInfo) => this.deliverBroadcastBinaryMessage(payload, rawInfo),
        onReady: () => settleAll(this.waiting.binary, true),
        onFailed: (err) => this.subscriptionFailed('binary', err),
      }),
    }
    this._end.onClose(() => {
      // What waits gets the end the close ends with, once that is decided: one its close callbacks removed too.
      void this._end.closed.then((ended) => this.failWaiting(ended ?? this._end._endError()))
      for (const route of Object.values(this.routes)) route.close()
      this.subscribers.text.clear()
      this.subscribers.binary.clear()
    })
  }

  static isServerBroadcast(value: unknown): value is ServerBroadcast {
    return hasProp(value, SERVER_BROADCAST_BRAND)
  }

  get id(): string {
    return this._end.id
  }

  get isClosed(): boolean {
    return this._end.isClosed
  }

  get isConnected(): boolean {
    return this._end.isConnected
  }

  get opened(): Promise<void> {
    return this._end.opened
  }

  get closed(): Promise<ChannelCloseResult> {
    return this._end.closed
  }

  messages(options?: { signal?: AbortSignal }) {
    return broadcastMessages<ChannelData<T>>(this, options, new MemoryAccount())
  }

  // Channel methods that don't apply to broadcast: throw at runtime.
  send(): never {
    assertUsage(false, '`send()` is not available on a `BroadcastChannel` — use `publish()`.')
  }
  sendBinary(): never {
    assertUsage(false, '`sendBinary()` is not available on a `BroadcastChannel` — use `publishBinary()`.')
  }
  listen(): never {
    assertUsage(false, '`listen()` is not available on a `BroadcastChannel` — use `subscribe()`.')
  }
  listenBinary(): never {
    assertUsage(false, '`listenBinary()` is not available on a `BroadcastChannel` — use `subscribeBinary()`.')
  }

  publish(data: ChannelData<T>, options?: BroadcastPublishOptions): Promise<ChannelPublishAck> {
    return this.publishTracked('text', textPayload(stringifyValue(data, 'publish'), options?.lossy))
  }

  /** In effect once its backend delivers what any server publishes to the key. */
  subscribe(callback: BroadcastListener<T>, options: { signal?: AbortSignal } = {}): Unsubscribe {
    return this.subscribeKind('text', callback, options)
  }

  publishBinary(data: Uint8Array, options?: BroadcastPublishOptions): Promise<ChannelPublishAck> {
    return this.publishTracked('binary', binaryPayload(data, options?.lossy))
  }

  subscribeBinary(callback: BroadcastBinaryListener, options: { signal?: AbortSignal } = {}): Unsubscribe {
    return this.subscribeKind('binary', callback, options)
  }

  onClose(callback: ChannelCloseCallback, options?: { signal?: AbortSignal }): () => void {
    return this._end.onClose(callback, options)
  }

  onOpen(callback: () => void, options?: { signal?: AbortSignal }): () => void {
    return this._end.onOpen(callback, options)
  }

  onDisconnect(callback: () => void, options?: { signal?: AbortSignal }): void {
    this._end.onDisconnect(callback, options)
  }

  onReconnect(callback: () => void, options?: { signal?: AbortSignal }): void {
    this._end.onReconnect(callback, options)
  }

  close(opts?: ChannelCloseOptions): Promise<ChannelCloseResult> {
    return this._end.close(opts)
  }

  abort(): void
  abort(abortValue: unknown, message?: string): void
  abort(abortValue?: unknown, message?: string): void {
    this._end.abort(abortValue, message)
  }

  private deliverBroadcastMessage(payload: string, rawInfo: WirePublishInfo): void {
    // Decoded only for a server listener: the page is sent the wire body as it came.
    if (this.subscribers.text.size > 0) {
      const info = { key: this.key, seq: rawInfo.seq, timestamp: rawInfo.timestamp }
      const publish = { data: decodePublish<T>(payload), info }
      if (invokeChannelListeners(this.subscribers.text.list(), callWithPublish, publish, this.onListenerError)) return
    }
    // Asked before a body is made, which admits it against the budget: a page that began to close costs nothing.
    if (!this.peerSubscriptions.text || this._end.isClosed)
      return this._end._passOver(this.streams.text, isLossy(payload), payload.length)
    this._end.deliver(bodyOf(payload, rawInfo, this.streams.text))
  }

  private deliverBroadcastBinaryMessage(payload: Uint8Array, rawInfo: WirePublishInfo): void {
    const info = { key: this.key, seq: rawInfo.seq, timestamp: rawInfo.timestamp }
    const publish = { data: payload, info }
    if (invokeChannelListeners(this.subscribers.binary.list(), callWithOwnBytes, publish, this.onListenerError)) return
    if (!this.peerSubscriptions.binary || this._end.isClosed)
      return this._end._passOver(this.streams.binary, isLossy(payload), payload.byteLength)
    this._end.deliver(bodyOf(payload, rawInfo, this.streams.binary))
  }

  // --- Internal broadcast helpers ---

  /** Its `opened` settles as a page's does: once the backend delivers to it what any server publishes to the key, or once
   *  it is removed, and it rejects where the broadcast ends first. One added to a closed broadcast whose kind isn't in
   *  effect never takes effect. */
  private subscribeKind<K extends BroadcastKind>(
    kind: K,
    callback: BroadcastListenerByKind<T>[K],
    options: { signal?: AbortSignal },
  ): Unsubscribe {
    if (options.signal?.aborted) return unsubscribeOf(() => {})
    const route = this.routes[kind]
    if (this._end.isClosed && !route.inEffect) return neverOpened(this._end._endError())
    // Both before its backend starts: it may deliver a message before its subscribe returns, which the listener hears,
    // and to which a listener may end the broadcast, which settles what waits with that end.
    const outcome = this.waitFor(kind)
    // Its route may be subscribed already, and get what the in-memory backend holds from before.
    const remove = this.subscribers[kind].add(getBroadcastPlane().fromNow(callback), {
      ...options,
      onRemove: () => {
        // Removed, it can no longer take effect, unless its subscription failed first: once its close callbacks were
        // called, it gets the end its close comes to.
        if (!this._end._closeFired) {
          this.waiting[kind].delete(outcome)
          outcome.settle(this.routes[kind].failure ?? true)
        }
        this.syncSubscription(kind)
      },
    })
    if (!this._end.isClosed) this.openRoute(kind, remove)
    return unsubscribeOf(remove, outcome)
  }

  /** What waits for `kind`'s subscription to take effect, settled at once where it is in effect. */
  private waitFor(kind: BroadcastKind): Outcome {
    const outcome = new Outcome()
    if (this.routes[kind].inEffect) outcome.settle(true)
    else this.waiting[kind].add(outcome)
    return outcome
  }

  /** Where it throws (outside a Cloudflare session), it keeps no subscriber of the call that threw. */
  private openRoute(kind: BroadcastKind, remove: () => void): void {
    try {
      this.routes[kind].open()
    } catch (err) {
      remove()
      throw err
    }
  }

  /** Its local subscribers waiting for their subscription to take effect get its end. */
  private failWaiting(endError: Error): void {
    settleAll(this.waiting.text, endError)
    settleAll(this.waiting.binary, endError)
  }

  /** Its subscribers waiting for `kind` get `err` now, and it ends once the page's want that may have refused it is
   *  applied: whether that want took effect decides what the page reads. */
  private subscriptionFailed(kind: BroadcastKind, err: Error): void {
    settleAll(this.waiting[kind], err)
    queueMicrotask(() => this._end.endSubscriptionFailed(err))
  }

  /** A closing broadcast keeps its subscription while a subscriber is left, and opens none. */
  private syncSubscription(kind: BroadcastKind): void {
    if (this.subscribers[kind].size === 0 && (this._end.isClosed || !this.peerSubscriptions[kind])) {
      this.routes[kind].close()
    } else if (!this._end.isClosed) {
      this.routes[kind].open()
    }
  }

  private publishTracked<Kind extends BroadcastKind>(
    kind: Kind,
    payload: BroadcastPayload<Kind>,
  ): Promise<ChannelPublishAck> {
    return markHandled(this._end.trackAck(Promise.resolve(this.publishPayload(kind, payload))))
  }

  private publishPayload<Kind extends BroadcastKind>(
    kind: Kind,
    payload: BroadcastPayload<Kind>,
  ): ChannelPublishAck | Promise<ChannelPublishAck> {
    assertPublishFitsPage(payload)
    return publishOnPlane({ key: this.key, kind }, payload)
  }

  /** @internal Without a shield, the page's payload is never parsed here. */
  _onPagePublish(serialized: string): ChannelPublishAck | Promise<ChannelPublishAck> {
    if (this._publishShield) {
      const result = this._publishShield(parse(serialized))
      if (result !== true) throw new ShieldValidationError(result)
    }
    return this.publishPayload('text', serialized)
  }

  /** @internal */
  _onPagePublishBinary(data: Uint8Array): ChannelPublishAck | Promise<ChannelPublishAck> {
    return this.publishPayload('binary', data)
  }

  /** @internal `BroadcastEndOwner`: in effect once its kind's backend subscription is, at once to leave it or to keep
   *  wanting a kind that took effect for it. One its backend refuses at once fails as one it gives up later does. */
  _onPageSubscription(kind: BroadcastKind, on: boolean): Promise<void> | undefined {
    const kept = on && this.peerSubscriptions[kind]
    this.peerSubscriptions[kind] = on
    if (!on) this._end._dropHeldOf(kind)
    try {
      this.syncSubscription(kind)
    } catch (err) {
      if (!on) throw err
      handleCallbackBug(err)
      return Promise.reject(err)
    }
    return on ? this.routes[kind].pageReady(kept) : undefined
  }

  /** @internal `BroadcastEndOwner`: the kind `stream` is of, or either kind without one. */
  _pageReads(stream?: string): boolean {
    const { text, binary } = this.peerSubscriptions
    if (stream === undefined) return text || binary
    return stream === this.streams.text ? text : stream === this.streams.binary && binary
  }
}

/** Public surface of a `BroadcastChannel` instance — same shape `Channel` uses to hide internal
 *  `_methods` from autocomplete on user-facing `chat.` etc. The underlying class is `ServerBroadcast`. */
type BroadcastChannel<T = unknown> = {
  readonly key: string
  readonly id: string
  readonly isClosed: boolean
  readonly isConnected: boolean
  readonly opened: Promise<void>
  readonly closed: Promise<ChannelCloseResult>
  messages(options?: { signal?: AbortSignal }): AsyncIterableIterator<
    ({ type: 'text'; data: ChannelData<T> } | { type: 'binary'; data: Uint8Array }) & { info: ChannelPublishInfo }
  >
  readonly [TELEFUNC_SHIELDS]: {
    data: ChannelData<T>
    ack: unknown
  }
  /** Serializes `data` as JSON: bytes go through `publishBinary()`. */
  publish(data: ChannelData<T>, options?: BroadcastPublishOptions): Promise<ChannelPublishAck>
  /** Receive `(data, info)` for each publish to the key. The subscription is in effect once it gets what any server
   *  publishes to the key (`opened`): while the broadcast backend is unreachable, that waits, and where the backend gives
   *  it up, the broadcast ends: with its error on the server, and on its page with a `ChannelClosedError` that says its
   *  subscription didn't take effect. A telefunction the page calls after `subscribe()` runs once the
   *  subscription is in effect, or once the broadcast ended.
   *
   *  https://telefunc.com/channel#chat-example */
  subscribe(callback: BroadcastListener<T>, options?: { signal?: AbortSignal }): Unsubscribe
  publishBinary(data: Uint8Array, options?: BroadcastPublishOptions): Promise<ChannelPublishAck>
  /** As `subscribe()`, for binary publishes. */
  subscribeBinary(callback: BroadcastBinaryListener, options?: { signal?: AbortSignal }): Unsubscribe
  onClose(callback: ChannelCloseCallback, options?: { signal?: AbortSignal }): () => void
  onOpen(callback: () => void, options?: { signal?: AbortSignal }): () => void
  onDisconnect(callback: () => void, options?: { signal?: AbortSignal }): void
  onReconnect(callback: () => void, options?: { signal?: AbortSignal }): void
  close(opts?: ChannelCloseOptions): Promise<ChannelCloseResult>
  abort(): void
  abort(abortValue: unknown, message?: string): void
}

/** A failed publish rejects, also when the backend or its transport throws, so a caller's `.catch()` sees it. */
function publishOnPlane<Kind extends BroadcastKind>(
  route: BroadcastRoute<Kind>,
  payload: BroadcastPayload<Kind>,
): ChannelPublishAck | Promise<ChannelPublishAck> {
  try {
    return markHandled(getBroadcastPlane().publish(route, payload))
  } catch (err) {
    return markHandled(Promise.reject(err))
  }
}

/** Throws where a publish makes a frame larger than a page reads, before a backend or a subscriber takes it. */
function assertPublishFitsPage(payload: string | Uint8Array): void {
  if (typeof payload !== 'string') return assertFitsPage(payload.byteLength, PUBLISH_BINARY_FRAME_OVERHEAD_BYTES)
  if (passesPage(payload, PUBLISH_FRAME_OVERHEAD_MAX_BYTES)) {
    assertFitsPage(utf8ByteLength(payload), PUBLISH_FRAME_OVERHEAD_MAX_BYTES)
  }
}

type BroadcastChannelOptions = {
  key: string
}

const BroadcastChannel = ServerBroadcast as {
  new <T = unknown>(opts: BroadcastChannelOptions): BroadcastChannel<T>
}

const globalObject = getGlobalObject('wire-protocol/channel/server/ServerBroadcast.ts', {
  /** One delivery hands every subscriber on this server the same `info`, so they share the body the first one makes. */
  publishBodies: new WeakMap<WirePublishInfo, PublishBody>(),
})

/** A lossy publish waits in its kind's `stream`, and a plain one goes after those of both: its key orders them all. */
function bodyOf(payload: string | Uint8Array, info: WirePublishInfo, stream: string): PublishBody {
  let body = globalObject.publishBodies.get(info)
  if (!body) {
    const lossy = isLossy(payload)
    body = PublishBody.from({ payload, info, stream: lossy ? stream : EVERY_STREAM, lossy })
    globalObject.publishBodies.set(info, body)
  }
  return body
}

const Broadcast = {
  /** Serializes `data` as JSON: bytes go through `publishBinary()`. */
  publish<U = unknown>(
    key: string,
    data: ChannelData<U>,
    options?: BroadcastPublishOptions,
  ): ChannelPublishAck | Promise<ChannelPublishAck> {
    assertBroadcastKey(key)
    const payload = textPayload(stringifyValue(data, 'publish'), options?.lossy)
    assertPublishFitsPage(payload)
    return publishOnPlane({ key, kind: 'text' }, payload)
  },
  /** Receive `(data, info)` for each publish to `key`, in effect once it gets what any server publishes to `key`. */
  subscribe<U = unknown>(key: string, callback: BroadcastListener<U>, options?: { signal?: AbortSignal }): Unsubscribe {
    if (options?.signal?.aborted) return unsubscribeOf(() => {})
    return subscribeRoute({ key, kind: 'text' }, decodePublish<U>, callback, options?.signal)
  },
  publishBinary(
    key: string,
    data: Uint8Array,
    options?: BroadcastPublishOptions,
  ): ChannelPublishAck | Promise<ChannelPublishAck> {
    assertBroadcastKey(key)
    const payload = binaryPayload(data, options?.lossy)
    assertPublishFitsPage(payload)
    return publishOnPlane({ key, kind: 'binary' }, payload)
  },
  /** As `subscribe()`, for binary publishes. */
  subscribeBinary(key: string, callback: BroadcastBinaryListener, options?: { signal?: AbortSignal }): Unsubscribe {
    if (options?.signal?.aborted) return unsubscribeOf(() => {})
    return subscribeRoute({ key, kind: 'binary' }, ownBytes, callback, options?.signal)
  },
}

/** A static subscriber, removed once its backend ends its subscription for good, once `signal` aborts (at once if it
 *  aborted while subscribing), or when the returned function runs. Its `opened` resolves once the subscription is in
 *  effect or removed, and rejects where its backend failed it first. */
function subscribeRoute<Kind extends BroadcastKind, Data>(
  route: BroadcastRoute<Kind>,
  decode: (payload: BroadcastPayload<Kind>) => Data,
  callback: (data: Data, info: ChannelPublishInfo) => unknown,
  signal: AbortSignal | undefined,
): Unsubscribe {
  assertBroadcastKey(route.key)
  const outcome = new Outcome()
  // Its backend may still hand it the rest of a batch delivered as it subscribes: once removed or aborted, none counts.
  let activeCallback: ((data: Data, info: ChannelPublishInfo) => unknown) | undefined = callback
  const subscription = new RouteSubscription({
    route,
    receiver: (payload, info) => {
      if (!activeCallback || signal?.aborted) return
      const data = decode(payload)
      withoutContext(callStaticListener, activeCallback, data, {
        key: route.key,
        seq: info.seq,
        timestamp: info.timestamp,
      })
    },
    onReady: () => outcome.settle(true),
    // An `opened` that resolved stays resolved.
    onFailed: (err) => {
      outcome.settle(err)
      remove()
    },
  })
  // Removed, it can no longer take effect, unless its subscription failed first.
  const remove = () => {
    if (!activeCallback) return
    activeCallback = undefined
    signal?.removeEventListener('abort', remove)
    outcome.settle(subscription.failure ?? true)
    subscription.close()
  }
  // Before it subscribes: its backend may abort it as it subscribes, from a listener or from `onBug`.
  signal?.addEventListener('abort', remove, { once: true })
  try {
    subscription.open()
  } catch (err) {
    signal?.removeEventListener('abort', remove)
    throw err
  }
  if (signal?.aborted) remove()
  return unsubscribeOf(remove, outcome)
}

/** Calls `callback`, and reports its error as a channel listener's is, but an Abort: there is no channel to close. */
function callStaticListener<D>(
  callback: (data: D, info: ChannelPublishInfo) => unknown,
  data: D,
  info: ChannelPublishInfo,
): void {
  try {
    const pending = callback(data, info)
    if (isPromise(pending)) pending.catch(reportStaticListenerError)
  } catch (err) {
    reportStaticListenerError(err)
  }
}

/** A text publish's data, as its publisher's `stringifyValue()` gave it: typed by the key's subscriber. */
function decodePublish<T>(payload: string): ChannelData<T> {
  return parse(payload) as ChannelData<T>
}

/** A publish as a channel's listeners get it. */
type Publish<D> = { data: D; info: ChannelPublishInfo }

function callWithPublish<D>(
  listener: (data: D, info: ChannelPublishInfo) => unknown,
  { data, info }: Publish<D>,
): unknown {
  return listener(data, info)
}

function callWithOwnBytes(listener: BroadcastBinaryListener, { data, info }: Publish<Uint8Array>): unknown {
  return listener(ownBytes(data), info)
}

/** A copy of its own, which a Node.js Buffer's slice() isn't: a listener may write into it or transfer its buffer. */
function ownBytes(payload: Uint8Array): Uint8Array {
  return new Uint8Array(binaryData(payload))
}

function reportStaticListenerError(err: unknown): void {
  if (!(err instanceof Abort)) handleCallbackBug(err)
}

function settleAll(waiting: Set<Outcome>, outcome: true | Error): void {
  for (const opened of waiting) opened.settle(outcome)
  waiting.clear()
}

type RouteReceiver<Kind extends BroadcastKind> = (payload: BroadcastPayload<Kind>, ordering: OrderingInfo) => void

type RouteSubscriptionOptions<Kind extends BroadcastKind> = {
  route: BroadcastRoute<Kind>
  receiver: RouteReceiver<Kind>
  /** A subscription it opened takes effect: its backend delivers to it what any server publishes to the route. */
  onReady: () => void
  /** A subscription it opened ended for good with `err`, told as it closes: its owner closes it. */
  onFailed: (err: Error) => void
}

/** Where a route's subscription is: none; inside its backend's subscribe, or the unsubscribe of the one a new plane
 *  replaces, which may deliver a message whose listener closes or opens it again (`wanted`); or subscribed, its
 *  subscription in effect or not yet. */
type RouteState = { tag: 'idle' } | RouteStarting | RouteSubscribed
type RouteStarting = { tag: 'starting'; wanted: boolean; subscription: BackendSubscription | null }
type RouteSubscribed = { tag: 'subscribed'; subscription: BackendSubscription }

/** A route's subscription while wanted, until its backend ends it for good; a transport that replaces the plane gets
 *  it. */
class RouteSubscription<Kind extends BroadcastKind> {
  private readonly route: BroadcastRoute<Kind>
  private readonly receiver: RouteReceiver<Kind>
  private readonly onReady: () => void
  private readonly onFailed: (err: Error) => void
  private state: RouteState = { tag: 'idle' }
  /** The page's wait for it to take effect: resolved by the first subscription that takes effect, on whichever plane is
   *  in effect by then; dropped unsettled where it closes first. A wait that comes once it took effect gets its own. */
  private establishing: Outcome | null = null

  constructor({ route, receiver, onReady, onFailed }: RouteSubscriptionOptions<Kind>) {
    this.route = route
    this.receiver = receiver
    this.onReady = onReady
    this.onFailed = onFailed
  }

  /** Whether a subscription it opened is in effect now: not while its backend lost it. */
  get inEffect(): boolean {
    return this.state.tag === 'subscribed' && this.state.subscription.state() === 'ready'
  }

  /** What the `ready` of the subscription it has or is starting rejected with, once that ended for good. */
  get failure(): Error | undefined {
    const { state } = this
    if (state.tag === 'subscribed') return state.subscription.failure
    return state.tag === 'starting' ? state.subscription?.failure : undefined
  }

  /** What a page's want of it waits for: nothing while in effect, or where the page keeps wanting it (`kept`) once it took
   *  effect for the page; else its subscription on the plane in effect taking effect. */
  pageReady(kept: boolean): Promise<void> | undefined {
    if (this.inEffect || (kept && this.establishing === null)) return undefined
    return (this.establishing ??= new Outcome()).promise
  }

  /** Subscribes unless a subscription is live; throws outside a Cloudflare session. */
  open(): void {
    if (this.state.tag === 'starting') this.state.wanted = true
    else if (this.state.tag === 'idle') this.subscribe()
  }

  /** Drops the page's pending wait unsettled, stops following the plane, and stops its subscription. */
  close(): void {
    this.establishing = null
    unfollowBroadcastPlane(this)
    const state = this.state
    if (state.tag === 'starting') {
      // Its subscription failed as it started, and reporting that closed it: its owner still gets the failure.
      const failure = state.wanted ? state.subscription?.failure : undefined
      state.wanted = false
      if (failure !== undefined) this.onFailed(failure)
      return
    }
    this.state = { tag: 'idle' }
    if (state.tag === 'subscribed') state.subscription.unsubscribe()
  }

  /** Subscribes on the plane that replaced this subscription's. One starting checks the plane once it subscribed. */
  planeReplaced(): void {
    if (this.state.tag === 'subscribed') this.resubscribe(this.state.subscription)
  }

  /** Ends `previous` and subscribes on the plane in effect now, unless a close came while `previous` ended. */
  private resubscribe(previous: BackendSubscription): void {
    const starting: RouteStarting = { tag: 'starting', wanted: true, subscription: null }
    this.state = starting
    try {
      previous.unsubscribe()
    } finally {
      this.state = { tag: 'idle' }
    }
    if (starting.wanted) this.subscribe()
  }

  /** On the plane in effect now, which it follows once subscribed there; the subscription keeps its own handle. */
  private subscribe(): void {
    const plane = getBroadcastPlane()
    const starting: RouteStarting = { tag: 'starting', wanted: true, subscription: null }
    this.state = starting
    let subscription: BackendSubscription
    try {
      subscription = plane.subscribe({ route: this.route, listener: this.receiver, binding: starting })
    } catch (err) {
      // It follows no plane it couldn't subscribe on (outside a Cloudflare session).
      unfollowBroadcastPlane(this)
      throw err
    } finally {
      this.state = { tag: 'idle' }
    }
    // A listener of a message its subscribe delivered closed it.
    if (!starting.wanted) return subscription.unsubscribe()
    // Or a transport replaced the plane.
    if (plane !== getBroadcastPlane()) return this.resubscribe(subscription)
    followBroadcastPlane(this)
    const subscribed: RouteSubscribed = { tag: 'subscribed', subscription }
    this.state = subscribed
    const tookEffect = () => {
      if (this.state !== subscribed) return
      // A wait that comes later gets its own.
      this.establishing?.settle(true)
      this.establishing = null
      this.onReady()
    }
    // A backend renews a subscription it lost, so one it closed with a failure is over: one its plane stopped has none.
    const ended = () => {
      const { failure } = subscription
      if (failure !== undefined) this.onFailed(failure)
    }
    if (subscription.state() === 'closed') return ended()
    if (subscription.state() === 'ready') tookEffect()
    subscription.onStateChange((state) => {
      if (state === 'ready') tookEffect()
      // Its own close unsubscribed it first: no end.
      else if (state === 'closed' && this.state === subscribed) ended()
    })
  }
}

function assertBroadcastKey(key: unknown): void {
  assertUsage(typeof key === 'string' && key.isWellFormed(), 'The broadcast key should be a well-formed string')
}
