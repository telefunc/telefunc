export { Broadcast, BroadcastChannel, ServerBroadcast }

import type {
  ChannelData,
  ChannelPublishAck,
  ChannelPublishInfo,
  BroadcastBinaryListener,
  BroadcastListener,
  ChannelCloseCallback,
  ChannelCloseOptions,
  ChannelCloseResult,
} from '../channel.js'
import type { TELEFUNC_SHIELDS } from '../../../node/shared/transformer/generateShield/shieldKey.js'
import { Outcome, makePublishInfo, neverOpened, stringifyValue, unsubscribeOf, type Unsubscribe } from '../channel.js'
import { broadcastMessages } from '../channelMessages.js'
import { ServerChannel, assertFitsPage, passesPage } from './ServerChannel.js'
import { handleCallbackBug } from '../../../node/server/runTelefunc/validateTelefunctionError.js'
import { getBroadcastAdapter } from '../../broadcast/broadcastAdapter.js'
import type {
  BroadcastPublishResult,
  BroadcastAdapter,
  BroadcastDelivery,
  Listening,
} from '../../broadcast/broadcastAdapter.js'
import { stringify } from '@brillout/json-serializer/stringify'
import { parse } from '@brillout/json-serializer/parse'
import { hasProp } from '../../../utils/hasProp.js'
import { toError } from '../../../utils/toError.js'
import { assert, assertUsage } from '../../../utils/assert.js'
import { channelMemory, MemoryAccount, PublishBody } from './channelMemory.js'
import { isPromise } from '../../../utils/isPromise.js'
import { utf8ByteLength } from '../../../utils/utf8ByteLength.js'
import { Listeners, type Registration } from '../../../utils/Listeners.js'
import { ChannelClosedError, ChannelOverflowError } from '../channelErrors.js'
import { createDeferred } from '../../../utils/createDeferred.js'
import { unrefTimer } from '../../../utils/unrefTimer.js'
import {
  ACK_STATUS,
  PUBLISH_BINARY_FRAME_OVERHEAD_BYTES,
  PUBLISH_FRAME_OVERHEAD_MAX_BYTES,
  encode,
  type AckResultStatus,
} from '../../wire/frame.js'
import { TAG, WIRE_ERROR_CODE, type WireErrorCode } from '../../wire/tags.js'
import type { ChannelDataFrame } from '../../wire/frame.js'
import type { WirePublishInfo } from '../../wire/publishInfo.js'
import { LossyStream } from '../LossyStream.js'
import type { IndexedPeer } from './IndexedPeer.js'
import type { AttachState, Want } from '../../wire/payloads.js'
import { assertIsNotBrowser } from '../../../utils/assertIsNotBrowser.js'
import { Abort } from '../../../node/server/Abort.js'
import { restoreContext } from '../../../node/server/context/context.js'
import type { EndingFrame } from '../ChannelLifecycle.js'
assertIsNotBrowser()

const SERVER_BROADCAST_BRAND: unique symbol = Symbol.for('ServerBroadcast')
const NOT_EVEN_NEWEST = 'the server could not hold even the newest message for its client'
const FELL_BEHIND =
  'its client fell behind what the server holds for it; `lossy: true` lets it drop older queued messages'
const NOT_IN_EFFECT =
  'Broadcast closed: its client subscribed, then made a telefunction call that ended before the subscription took effect'
const NOT_IN_EFFECT_IN_TIME =
  'Broadcast closed: its subscription did not take effect within `connectTtl` of a telefunction call its client made after subscribing'

/** `calling-backend`: inside the backend's subscribe call, which can deliver a publish before it returns.
 *  `waiting-for-backend`: the call returned and its `opened` is pending. */
type SubscriptionState =
  | { status: 'none' }
  | { status: 'calling-backend' }
  | { status: 'waiting-for-backend'; unsubscribe: () => void }
  | { status: 'active'; unsubscribe: () => void }

const NO_SUBSCRIPTION = { status: 'none' } as const
type Subscription = { state: SubscriptionState; waiting: Set<Outcome> }

type PublishState =
  | { status: 'first-attach'; queued: PublishBody[] }
  | { status: 'attached' }
  | { status: 'disconnected'; replayPeer: IndexedPeer }
  | { status: 'abort-owed'; peer: IndexedPeer | null; queued?: PublishBody[] }
  | { status: 'ended'; queued?: PublishBody[] }

class ServerBroadcast<T = unknown> extends ServerChannel {
  readonly [SERVER_BROADCAST_BRAND] = true
  /** Validates incoming client publishes. The server creates publish acknowledgements. */
  declare readonly [TELEFUNC_SHIELDS]: {
    data: ChannelData<T>
    ack: unknown
  }
  readonly key: string

  private readonly broadcastListeners = new Listeners<BroadcastListener<T>>()
  private readonly broadcastBinaryListeners = new Listeners<BroadcastBinaryListener>()
  private adapter: BroadcastAdapter | null = null
  private readonly textSubscription: Subscription = { state: NO_SUBSCRIPTION, waiting: new Set() }
  private readonly binarySubscription: Subscription = { state: NO_SUBSCRIPTION, waiting: new Set() }
  private publishes: PublishState = { status: 'first-attach', queued: [] }
  /** Why the broadcast overflowed: a decided end that waits for its owner to send it (`endIfOverflowed`); null once
   *  its publishes ended. */
  private pendingOverflowReason: string | null = null
  /** The latest subscription request from the page. */
  private pageWant: Readonly<Want> = { version: 0, text: false, binary: false }

  readonly lossy: boolean
  private readonly lossyPublishes: LossyStream<PublishBody> | null

  constructor(opts: BroadcastChannelOptions) {
    super()
    const { key, lossy = false } = opts
    assertUsage(typeof lossy === 'boolean', "`new BroadcastChannel()`'s `lossy` should be a boolean")
    this.key = key
    this.lossy = lossy
    this.lossyPublishes = lossy
      ? new LossyStream({
          path: () => this.lossyPath(),
          hand: (body) => {
            const peer = this.publishes.status === 'disconnected' ? this.publishes.replayPeer : this.peer
            assert(peer)
            peer.sendPublish(body)
          },
          hold: (body) => this._memory.hold(body),
          letGo: (body) => this._memory.letGo(body),
          dropReplaceable: () => this.dropUnhanded(),
          // A broadcast's publishes count against no credit.
          outOfCredit: () => false,
          bytes: (body) => body.frame.byteLength,
        })
      : null
  }

  /** Calls waiting for the page's subscriptions or for the broadcast to end. */
  private readonly callWaits = new Set<() => void>()

  static isServerBroadcast(value: unknown): value is ServerBroadcast {
    return hasProp(value, SERVER_BROADCAST_BRAND)
  }

  // Channel methods that don't apply to broadcast: throw at runtime.
  override send(): never {
    assertUsage(false, '`send()` is not available on a `BroadcastChannel` — use `publish()`.')
  }
  override sendBinary(): never {
    assertUsage(false, '`sendBinary()` is not available on a `BroadcastChannel` — use `publishBinary()`.')
  }
  override listen(): never {
    assertUsage(false, '`listen()` is not available on a `BroadcastChannel` — use `subscribe()`.')
  }
  override listenBinary(): never {
    assertUsage(false, '`listenBinary()` is not available on a `BroadcastChannel` — use `subscribeBinary()`.')
  }

  publish(data: ChannelData<T>): Promise<ChannelPublishAck> {
    const serialized = stringifyValue(data, 'publish')
    const ret = this.lifecycle.trackAck(Promise.resolve(this.publishBroadcast(serialized)))
    ret.catch(() => {})
    return ret
  }

  override messages(options?: { signal?: AbortSignal }) {
    return broadcastMessages<ChannelData<T>>(this, options, new MemoryAccount())
  }

  /** Subscribes to text publishes. See https://telefunc.com/channel#broadcastchannel-methods. */
  subscribe(callback: BroadcastListener<T>, options: { signal?: AbortSignal } = {}): Unsubscribe {
    return this.addSubscriber(this.broadcastListeners, 'text', callback, options)
  }

  publishBinary(data: Uint8Array): Promise<ChannelPublishAck> {
    const ret = this.lifecycle.trackAck(Promise.resolve(this.publishBinaryBroadcast(data)))
    ret.catch(() => {})
    return ret
  }

  subscribeBinary(callback: BroadcastBinaryListener, options: { signal?: AbortSignal } = {}): Unsubscribe {
    return this.addSubscriber(this.broadcastBinaryListeners, 'binary', callback, options)
  }

  /** Registers the listener before starting the backend, which can deliver synchronously. */
  private addSubscriber<L>(
    listeners: Listeners<L>,
    kind: 'text' | 'binary',
    callback: L,
    options: { signal?: AbortSignal },
  ): Unsubscribe {
    const { signal } = options
    if (signal?.aborted) return unsubscribeOf(() => {})
    if (this._phase === 'ended') return neverOpened(this.endError())
    const { state, waiting } = kind === 'binary' ? this.binarySubscription : this.textSubscription
    const outcome = new Outcome()
    if (state.status === 'active') outcome.settle(true)
    else waiting.add(outcome)
    const remove = listeners.add(callback, {
      signal,
      onRemove: () => {
        // Once close callbacks have run, removal reports the channel's end.
        waiting.delete(outcome)
        outcome.settle(this.lifecycle.closeFired ? this.endError() : true)
        this.unsubscribeUnusedBroadcasts()
      },
    })
    if (kind === 'binary') this.subscribeBinaryBroadcast('local')
    else this.subscribeBroadcast('local')
    return unsubscribeOf(remove, outcome)
  }

  // --- Transport callbacks ---

  protected override dispatchDataFrame(frame: ChannelDataFrame): void {
    if (frame.tag === TAG.PUBLISH_ACK_REQ) {
      void this._onPeerPublishAckReqMessage(frame.text, frame.seq)
      return
    }
    if (frame.tag === TAG.PUBLISH_BINARY_ACK_REQ) {
      void this._onPeerPublishBinaryAckReqMessage(frame.data, frame.seq)
      return
    }
    super.dispatchDataFrame(frame)
  }

  // The broadcast owns the payload. The request reserves space for its answer only.
  _onPeerPublishAckReqMessage(text: string, seq: number): Promise<void> {
    return this.answerHeld(seq, 0, () => this.dispatchPublishAckReq(text, seq))
  }

  _onPeerPublishBinaryAckReqMessage(data: Uint8Array, seq: number): Promise<void> {
    return this.answerHeld(seq, 0, () => this.dispatchPublishAckReq(data, seq))
  }

  /** Immediate delivery uses live listeners. Queued delivery uses the listeners captured at publish time. */
  private deliverBroadcastMessage(
    serialized: string,
    rawInfo: WirePublishInfo,
    delivery: BroadcastDelivery | undefined,
    listeners: Iterable<Registration<BroadcastListener<T>>>,
  ): void {
    // Decode only for server listeners. The page receives the serialized payload.
    let decoded: { data: ChannelData<T>; info: ChannelPublishInfo } | undefined
    for (const { listener } of listeners) {
      if (!listener) continue
      decoded ??= {
        data: decodePublish<T>(serialized),
        info: makePublishInfo(this.key, rawInfo.seq, rawInfo.timestamp),
      }
      if (this.callListener(listener, decoded.data, decoded.info)) return
    }
    if (!this.takesPublish(this.pageWant.text)) return this.endIfOverflowed()
    const body = bodyOf(encode.publish, serialized, rawInfo, delivery, this.owner, this.replaceIn)
    this.forwardPublish(body)
  }

  private deliverBroadcastBinaryMessage(
    data: Uint8Array,
    rawInfo: WirePublishInfo,
    delivery: BroadcastDelivery | undefined,
    listeners: Iterable<Registration<BroadcastBinaryListener>>,
  ): void {
    let info: ChannelPublishInfo | undefined
    for (const { listener } of listeners) {
      if (!listener) continue
      info ??= makePublishInfo(this.key, rawInfo.seq, rawInfo.timestamp)
      // Give each listener its own bytes so it can mutate or transfer them.
      if (this.callListener(listener, new Uint8Array(data), info)) return
    }
    if (!this.takesPublish(this.pageWant.binary)) return this.endIfOverflowed()
    const body = bodyOf(encode.publishBinary, data, rawInfo, delivery, this.owner, this.replaceIn)
    this.forwardPublish(body)
  }

  /** Returns true if the listener aborted the channel and delivery must stop. */
  private callListener<D>(
    listener: (data: D, info: ChannelPublishInfo) => unknown,
    data: D,
    info: ChannelPublishInfo,
  ): boolean {
    try {
      const result = listener(data, info)
      if (isPromise(result)) result.catch((err: unknown) => this.lifecycle.handleCallbackError(err))
    } catch (err) {
      return this.lifecycle.handleCallbackError(err)
    }
    return false
  }

  /** Check the subscription and channel before admitting the publish to the memory budget. */
  private takesPublish(subscribed: boolean): boolean {
    return subscribed && this._phase === 'open'
  }

  /** Its callers checked `takesPublish`: the channel is open. */
  private forwardPublish(body: PublishBody): void {
    const state = this.publishes
    assert(state.status !== 'ended')
    if (this.pendingOverflowReason !== null) return this.endIfOverflowed()
    if (!body.fits()) return this.overflow(this.lossy ? NOT_EVEN_NEWEST : FELL_BEHIND, this.owner)
    if (state.status === 'first-attach') {
      if (this.lossy) this.dropBeforeAttach()
      state.queued.push(body)
      this._memory.hold(body)
      if (this._memory.heldBytes > channelMemory.maxChannelMemory()) {
        this.dropBeforeAttach()
        this.overflow(this.lossy ? NOT_EVEN_NEWEST : FELL_BEHIND, this.owner)
      }
      return
    }
    const peer = state.status === 'disconnected' ? state.replayPeer : this.peer
    assert(peer)
    if (this.lossyPublishes) return this.lossyPublishes.send(body)
    peer.sendPublish(body)
    const most = channelMemory.maxChannelMemory()
    if (this._memory.heldBytes > most) this.shed(most, this.owner)
  }

  private dropBeforeAttach(): PublishBody[] | undefined {
    const state = this.publishes
    if (state.status === 'attached' || state.status === 'disconnected') return
    const queued = state.queued
    if (!queued?.length) return
    state.queued = []
    for (const body of queued) this._memory.letGo(body)
    return queued
  }

  override close(opts?: ChannelCloseOptions): Promise<ChannelCloseResult> {
    this.endIfOverflowed()
    return super.close(opts)
  }

  /** @internal */
  override _stopSending(): void {
    super._stopSending()
    this.lossyPublishes?.flush()
  }

  override abort(abortValue?: unknown, message?: string): void {
    this.endIfOverflowed()
    super.abort(abortValue, message)
  }

  protected override onPageHas(lastSeq: number): void {
    super.onPageHas(lastSeq)
    this.lossyPublishes?.mayGo()
  }

  /** A reliable broadcast sends queued publishes before its abort. A lossy broadcast drops them. */
  protected override onAbortOwed(): void {
    const state = this.publishes
    assert(state.status !== 'ended' && state.status !== 'abort-owed')
    this.publishes = {
      status: 'abort-owed',
      peer: this.peer,
      queued: state.status === 'first-attach' ? state.queued : undefined,
    }
    if (!this.lossy) return
    this.dropBeforeAttach()
    super.onAbortOwed()
  }

  /** Drops publishes the wire has yet to accept, of a channel its mux registered. An ended channel keeps its replay. */
  protected override dropUnhanded(): void {
    if (this._phase === 'ended') return
    this.dropBeforeAttach()
    if (this.peer) {
      this.peer.dropUnhanded()
      return
    }
    const replay = this._replayBuffer
    assert(replay !== null)
    replay.dropNewestPublishes(this.unhanded())
  }

  /** Drops a superseded lossy publish on the same key and server object before admitting its successor. */
  private readonly replaceIn = (holder: unknown, body: PublishBody): void => {
    if (!ServerBroadcast.isServerBroadcast(holder) || !holder.lossyPublishes) return
    if (holder.key !== this.key || holder.owner !== this.owner) return
    const subscribed = wantsBody(holder.pageWant, body)
    if (holder.takesPublish(subscribed)) holder.lossyPublishes.letWaitingGo()
    else if (subscribed && holder._phase === 'closing') holder.keepOnlyNewest()
  }

  /** Drops all but the newest publish waiting for the wire, of a channel on the memory ledger. */
  private keepOnlyNewest(): void {
    if (this.peer) return this.peer.dropUnhandedButNewest()
    const replay = this._replayBuffer
    assert(replay !== null)
    replay.dropBeforeNewestPublish(this.unhanded())
  }

  /** Counts publishes the current wire has yet to accept, or all publishes while the page is disconnected. */
  private unhanded(): number {
    const peer = this.publishes.status === 'abort-owed' ? this.publishes.peer : this.peer
    return peer?.unhanded() ?? Number.POSITIVE_INFINITY
  }

  /** The newest publish the wire has yet to accept. */
  get newestUnhanded(): PublishBody | undefined {
    if (this._phase === 'ended') return undefined
    // Read on the memory ledger, which a channel joins as its mux registers it.
    const replay = this._replayBuffer
    assert(replay !== null)
    return (
      this.lossyPublishes?.held ??
      (this.publishes.status === 'first-attach' ? this.publishes.queued.at(-1) : undefined) ??
      (this.unhanded() === 0 ? undefined : replay.newestPublish())
    )
  }

  /** Identifies the server object from the wire or the original telefunction request. */
  private get ownerRequest(): Request | undefined {
    const { attachment } = this
    if (attachment.tag === 'local' || attachment.tag === 'released') return undefined
    return this.peer?.request ?? attachment.reg.request
  }

  private get owner(): string | undefined {
    return this.adapter?.ownerOf?.(this.ownerRequest)
  }

  /** Frees queued publishes. A gap in reliable delivery ends the channel, and a lossy channel keeps its newest publish if it fits. */
  shed(toBytes: number, owner?: string): void {
    const replay = this._replayBuffer
    const state = this.publishes
    if (state.status === 'ended') return
    // Only the memory ledger, which a channel joins as its mux registers it, and an open channel's own publish shed.
    assert(replay !== null)
    if (this.lossy && toBytes > 0) return
    if (toBytes === 0) this.lossyPublishes?.dispose()
    const queued = state.status === 'first-attach' || state.status === 'abort-owed' ? state.queued : undefined
    const canDropQueued = (queued?.length ?? 0) > (toBytes === 0 ? 0 : 1) && this._memory.heldBytes > toBytes
    const gap = canDropQueued ? !!this.dropBeforeAttach() : replay.dropFromGap(toBytes, this.unhanded()) > 0
    const peer = state.status === 'abort-owed' ? state.peer : this.peer
    if (gap) {
      peer?.sender.dropWaitingFrom(peer.index, 'publish')
      this.dropPendingFrames()
    }
    if (toBytes === 0 && this._phase !== 'ended') this.overflow(NOT_EVEN_NEWEST, owner)
    else if (gap) this.overflow(FELL_BEHIND, owner)
  }

  /** Drops publishes, acknowledgements, and end frames queued before attach. */
  protected override dropPendingFrames(): void {
    this.dropBeforeAttach()
    super.dropPendingFrames()
  }

  /** Flushes pending publishes before sending their acknowledgement. */
  protected override sendAckRes(ackedSeq: number, result: string, status?: AckResultStatus): void {
    if (this.pendingOverflowReason !== null) return this.endIfOverflowed()
    this.lossyPublishes?.flush()
    super.sendAckRes(ackedSeq, result, status)
  }

  /** Defers close callbacks until memory reclamation returns. Only the channel's owner can send its end. */
  private overflow(why: string, owner: string | undefined): void {
    assert(this.publishes.status !== 'ended')
    this.pendingOverflowReason ??= why
    if (owner === this.owner) queueMicrotask(() => this.endIfOverflowed())
  }

  private endIfOverflowed(): void {
    const state = this.publishes
    const reason = this.pendingOverflowReason
    if (reason === null) return
    if (this._phase !== 'ended') {
      this.endWithError(WIRE_ERROR_CODE.OVERFLOW, new ChannelOverflowError(`Broadcast closed: ${reason}`))
    } else if (state.status === 'abort-owed') {
      this.publishes = { status: 'ended', queued: state.queued }
      this.pendingOverflowReason = null
      this.replaceEnd(WIRE_ERROR_CODE.OVERFLOW, state.peer)
    }
  }

  /** Applies newer subscription requests while the channel is open. */
  protected override onPeerWant(want: Want): void {
    if (this._phase === 'open' && want.version > this.pageWant.version) this.applyPageWant(want)
  }

  private applyPageWant(want: Want): void {
    this.pageWant = want
    if (want.text) this.subscribeBroadcast('page')
    if (want.binary) this.subscribeBinaryBroadcast('page')
    // A page that unsubscribed from both kinds can drop its queued publishes.
    if (!want.text && !want.binary) this.dropUnhanded()
    this.unsubscribeUnusedBroadcasts()
  }

  /** Confirms the subscriptions to the page and releases calls waiting for them. */
  override _confirmWant(): void {
    if (this.pageWant.version === 0 || !this.pageWantInEffect()) return
    this.peer?.sendWanted(this.pageWant.version)
    for (const goOn of this.callWaits) goOn()
    this.callWaits.clear()
  }

  private pageWantInEffect(): boolean {
    const { text, binary } = this.pageWant
    if (text && this.textSubscription.state.status !== 'active') return false
    return !binary || this.binarySubscription.state.status === 'active'
  }

  /** Waits for the requested subscriptions. A cancelled or expired wait ends the broadcast. */
  override _applyCallWant(want: Want, callAborted: AbortSignal, waitAtMost: number): Promise<void> | undefined {
    this.onPeerWant(want)
    this._confirmWant()
    // A closing broadcast releases the call when it ends.
    if (want.version > this.pageWant.version) return this.closed.then(() => {})
    if (this._phase === 'ended' || this.pageWantInEffect()) return
    return this.inEffectOrEnded(callAborted, waitAtMost)
  }

  /** Releases the call's timer and abort listener when the wait settles. */
  private async inEffectOrEnded(callAborted: AbortSignal, waitAtMost: number): Promise<void> {
    const inEffect = createDeferred()
    this.callWaits.add(inEffect.resolve)
    const end = (message: string) => this.endWithError(WIRE_ERROR_CODE.NOT_IN_EFFECT, new ChannelClosedError(message))
    const endAborted = () => end(NOT_IN_EFFECT)
    if (callAborted.aborted) endAborted()
    else callAborted.addEventListener('abort', endAborted, { once: true })
    const timer = unrefTimer(setTimeout(() => end(NOT_IN_EFFECT_IN_TIME), waitAtMost))
    await inEffect.promise
    clearTimeout(timer)
    callAborted.removeEventListener('abort', endAborted)
  }

  private unsubscribeUnusedBroadcasts(): void {
    if (!this.pageWant.binary && this.broadcastBinaryListeners.size === 0) {
      this.stopSubscription(this.binarySubscription)
    }
    if (!this.pageWant.text && this.broadcastListeners.size === 0) {
      this.stopSubscription(this.textSubscription)
    }
  }

  private stopSubscription(subscription: Subscription): void {
    const { state } = subscription
    subscription.state = NO_SUBSCRIPTION
    if (state.status === 'waiting-for-backend' || state.status === 'active') state.unsubscribe()
  }

  // Send queued publishes for the kinds the page still wants before sending its other buffered frames.
  protected override sendHeldForAttach(peer: IndexedPeer): void {
    const held = this.dropBeforeAttach()
    if (this._phase !== 'ended') {
      const state = this.publishes
      assert(state.status !== 'ended' && state.status !== 'abort-owed')
      this.publishes = { status: 'attached' }
    }
    if (held) for (const body of held) if (wantsBody(this.pageWant, body)) peer.sendPublish(body)
  }

  override _attachPeer(peer: IndexedPeer, state: AttachState, endMissing = false): void {
    const publishes = this.publishes
    if (publishes.status === 'abort-owed' && this._phase === 'ended') publishes.peer = peer
    // A reconnect's want can send new publishes directly to its new peer.
    if (publishes.status === 'disconnected') this.publishes = { status: 'attached' }
    super._attachPeer(peer, state, endMissing)
    this.endIfOverflowed()
  }

  override _acknowledge(): void {
    super._acknowledge()
    this.endIfOverflowed()
  }

  /** @internal Releases resources once the page needs nothing more from this channel. */
  override _release(): void {
    super._release()
    this.publishes = { status: 'ended' }
    this.pendingOverflowReason = null
  }

  /** Drops the disconnected wire's reference to an outstanding abort. */
  override _onPeerDisconnect(peer: IndexedPeer, reconnectTimeout: number): void {
    const state = this.publishes
    if (state.status === 'abort-owed' && state.peer?.sender === peer.sender) state.peer = null
    const attached = this.peer
    if (state.status === 'attached' && attached?.sender === peer.sender) {
      this.publishes = { status: 'disconnected', replayPeer: attached }
    }
    super._onPeerDisconnect(peer, reconnectTimeout)
  }

  /** An error discards the publishes queued before the first attach. */
  protected override endWithError(reason: WireErrorCode, err: Error): void {
    if (this._phase !== 'ended') this.dropBeforeAttach()
    super.endWithError(reason, err)
  }

  /** Reports an overflow if it occurs before the close times out. */
  override _sendEnding(frame: EndingFrame): void {
    if (frame.kind === 'timedOut' && this.pendingOverflowReason !== null) return this.endIfOverflowed()
    super._sendEnding(frame)
  }

  override _finalize(err: Error | undefined): void {
    if (this.endsPageGone) this.dropBeforeAttach()
    this.lossyPublishes?.dispose()
    const state = this.publishes
    if (state.status !== 'abort-owed') {
      this.publishes = { status: 'ended', queued: state.status === 'first-attach' ? state.queued : undefined }
      this.pendingOverflowReason = null
    }
    this.stopSubscription(this.textSubscription)
    this.stopSubscription(this.binarySubscription)
    super._finalize(err)
    // Reject subscriptions still waiting for the backend.
    const endError = this.endError()
    settleAll(this.textSubscription.waiting, endError)
    settleAll(this.binarySubscription.waiting, endError)
    for (const goOn of this.callWaits) goOn()
    this.callWaits.clear()
    this.broadcastListeners.clear()
    this.broadcastBinaryListeners.clear()
  }

  // --- Internal broadcast helpers ---

  /** The installed adapter, which the channel keeps from its first use. */
  private broadcastAdapter(): BroadcastAdapter {
    this.adapter ??= getBroadcastAdapter()
    return this.adapter
  }

  private subscribeBroadcast(origin: 'page' | 'local'): void {
    const listeners = this.broadcastListeners
    this.startListening(this.textSubscription, listeners, origin, () => {
      const deliver = Object.assign(
        (serialized: string, info: WirePublishInfo, delivery?: BroadcastDelivery) =>
          this.deliverBroadcastMessage(serialized, info, delivery, listeners.live()),
        {
          taken: () => {
            const snapshot = listeners.list()
            return (serialized: string, info: WirePublishInfo, delivery?: BroadcastDelivery) =>
              this.deliverBroadcastMessage(serialized, info, delivery, snapshot)
          },
        },
      )
      return this.broadcastAdapter().subscribe(this.key, deliver, this.ownerRequest)
    })
  }

  private subscribeBinaryBroadcast(origin: 'page' | 'local'): void {
    const listeners = this.broadcastBinaryListeners
    this.startListening(this.binarySubscription, listeners, origin, () => {
      const deliver = Object.assign(
        (data: Uint8Array, info: WirePublishInfo, delivery?: BroadcastDelivery) =>
          this.deliverBroadcastBinaryMessage(data, info, delivery, listeners.live()),
        {
          taken: () => {
            const snapshot = listeners.list()
            return (data: Uint8Array, info: WirePublishInfo, delivery?: BroadcastDelivery) =>
              this.deliverBroadcastBinaryMessage(data, info, delivery, snapshot)
          },
        },
      )
      return this.broadcastAdapter().subscribeBinary(this.key, deliver, this.ownerRequest)
    })
  }

  private startListening<L>(
    subscription: Subscription,
    listeners: Listeners<L>,
    origin: 'page' | 'local',
    subscribe: () => Listening,
  ): void {
    if (subscription.state.status !== 'none') return
    // A backend can deliver a publish synchronously, so mark the subscription before calling it.
    const calling: SubscriptionState = { status: 'calling-backend' }
    subscription.state = calling
    let started: Listening
    try {
      started = subscribe()
    } catch (err) {
      const error = toError(err)
      if (origin === 'page') {
        void this.whenListening(subscription, calling, Outcome.failed(error))
        return
      }
      if (subscription.state === calling) subscription.state = NO_SUBSCRIPTION
      settleAll(subscription.waiting, error)
      listeners.clear()
      throw err
    }
    if (subscription.state !== calling) return started.unsubscribe()
    if (started.opened) {
      const waiting: SubscriptionState = { status: 'waiting-for-backend', unsubscribe: started.unsubscribe }
      subscription.state = waiting
      void this.whenListening(subscription, waiting, started.opened)
      return
    }
    subscription.state = { status: 'active', unsubscribe: started.unsubscribe }
    settleAll(subscription.waiting, true)
  }

  private async whenListening(subscription: Subscription, pending: SubscriptionState, opened: Outcome): Promise<void> {
    try {
      await opened.promise
    } catch (err) {
      if (subscription.state !== pending) return
      handleCallbackBug(err)
      return this.endWithError(WIRE_ERROR_CODE.NOT_IN_EFFECT, toError(err))
    }
    if (subscription.state !== pending) return
    // Only a start that returned has an `opened` that can succeed.
    assert(pending.status === 'waiting-for-backend')
    subscription.state = { status: 'active', unsubscribe: pending.unsubscribe }
    settleAll(subscription.waiting, true)
    this._confirmWant()
  }

  private publishBroadcast(serialized: string): ChannelPublishAck | Promise<ChannelPublishAck> {
    assertPublishFitsPage(serialized)
    // Clear any request context once so broadcast subscribers never see the publisher's.
    return receiptOf(
      this.key,
      restoreContext(null, () => this.broadcastAdapter().publish(this.key, serialized)),
    )
  }

  private publishBinaryBroadcast(data: Uint8Array): ChannelPublishAck | Promise<ChannelPublishAck> {
    assertPublishFitsPage(data)
    // Clear any request context once so broadcast subscribers never see the publisher's.
    return receiptOf(
      this.key,
      restoreContext(null, () => this.broadcastAdapter().publishBinary(this.key, data)),
    )
  }

  /** The shield checks text publishes only, as it does text messages. */
  private async dispatchPublishAckReq(data: string | Uint8Array, seq: number): Promise<void> {
    try {
      let receipt: ChannelPublishAck
      if (typeof data === 'string') {
        const validateData = this._validators.get('data')
        const verdict = validateData ? validateData(parse(data)) : true
        // The client uses this status to reject with `ShieldValidationError`.
        if (verdict !== true) return this.sendAckRes(seq, verdict, ACK_STATUS.SHIELD_ERROR)
        receipt = await this.publishBroadcast(data)
      } else {
        receipt = await this.publishBinaryBroadcast(data)
      }
      this.sendAckRes(seq, stringify(receipt))
    } catch (err) {
      this.answerFailed(seq, err)
    }
  }
}

/** A server broadcast that a telefunction can return to its client. See https://telefunc.com/channel#new-broadcastchannel. */
type BroadcastChannel<T = unknown> = {
  readonly key: string
  readonly id: string
  readonly isClosed: boolean
  readonly opened: Promise<void>
  readonly closed: Promise<ChannelCloseResult>
  messages(options?: {
    signal?: AbortSignal
  }): AsyncIterableIterator<
    ({ type: 'text'; data: ChannelData<T> } | { type: 'binary'; data: Uint8Array }) & { info: ChannelPublishInfo }
  >
  readonly [TELEFUNC_SHIELDS]: {
    data: ChannelData<T>
    ack: unknown
  }
  /** Serializes `data` as JSON: bytes go through `publishBinary()`. */
  publish(data: ChannelData<T>): Promise<ChannelPublishAck>
  /** Receives publishes to the key. `opened` resolves when the backend registers the subscription or it is removed, and rejects if the channel ends first.
   * https://telefunc.com/channel#broadcastchannel-methods
   */
  subscribe(callback: BroadcastListener<T>, options?: { signal?: AbortSignal }): Unsubscribe
  publishBinary(data: Uint8Array): Promise<ChannelPublishAck>
  /** As `subscribe()`, for binary publishes. */
  subscribeBinary(callback: BroadcastBinaryListener, options?: { signal?: AbortSignal }): Unsubscribe
  onClose(callback: ChannelCloseCallback, options?: { signal?: AbortSignal }): () => void
  onOpen(callback: () => void, options?: { signal?: AbortSignal }): () => void
  close(opts?: ChannelCloseOptions): Promise<ChannelCloseResult>
  abort(): void
  abort(abortValue: unknown, message?: string): void
}

type BroadcastChannelOptions = {
  key: string
  /** Drops older queued messages for a slow subscriber to make room for newer ones. The channel closes with
   * `ChannelOverflowError` if even the newest message cannot fit. On the client, a publish also takes the place of
   * its earlier publishes still waiting to be sent, which then resolve with its receipt.
   * https://telefunc.com/channel#broadcastchannel-methods
   * @default false
   */
  lossy?: boolean
}

const BroadcastChannel = ServerBroadcast as {
  new <T = unknown>(opts: BroadcastChannelOptions): BroadcastChannel<T>
}

function wantsBody(want: Readonly<Want>, body: PublishBody): boolean {
  return body.frame[0] === TAG.PUBLISH_BINARY ? want.binary : want.text
}

function bodyOf<T>(
  encodeBody: (data: T, info: WirePublishInfo) => Uint8Array<ArrayBuffer>,
  data: T,
  info: WirePublishInfo,
  delivery: BroadcastDelivery | undefined,
  owner: string | undefined,
  replace: (holder: unknown, body: PublishBody) => void,
): PublishBody {
  let body = delivery?.body
  if (!body) {
    body = new PublishBody(encodeBody(data, info))
    body.admit(owner, replace)
    if (delivery) delivery.body = body
  }
  return body
}

/** Throws where a publish makes a frame larger than a page reads, before an adapter or a subscriber takes it. */
function assertPublishFitsPage(data: string | Uint8Array): void {
  if (typeof data !== 'string') return assertFitsPage(data.byteLength, PUBLISH_BINARY_FRAME_OVERHEAD_BYTES)
  if (passesPage(data, PUBLISH_FRAME_OVERHEAD_MAX_BYTES)) {
    assertFitsPage(utf8ByteLength(data), PUBLISH_FRAME_OVERHEAD_MAX_BYTES)
  }
}

/** Adds the broadcast key to the adapter's receipt. */
function receiptOf(
  key: string,
  result: BroadcastPublishResult | Promise<BroadcastPublishResult>,
): ChannelPublishAck | Promise<ChannelPublishAck> {
  const toAck = (r: BroadcastPublishResult): ChannelPublishAck => ({
    key,
    seq: r.seq,
    timestamp: r.timestamp,
    meta: r.meta,
  })
  if (!isPromise(result)) return toAck(result)
  const receipt = result.then(toAck)
  receipt.catch(() => {})
  return receipt
}

const Broadcast = {
  /** Serializes `data` as JSON: bytes go through `publishBinary()`. */
  publish<U = unknown>(key: string, data: ChannelData<U>): ChannelPublishAck | Promise<ChannelPublishAck> {
    const adapter = getBroadcastAdapter()
    const serialized = stringifyValue(data, 'publish')
    assertPublishFitsPage(serialized)
    // Clear any request context once so broadcast subscribers never see the publisher's.
    return receiptOf(
      key,
      restoreContext(null, () => adapter.publish(key, serialized)),
    )
  },
  /** Receives publishes to the key. `opened` resolves when the backend registers the subscription or it is removed.
   * https://telefunc.com/channel#broadcast
   */
  subscribe<U = unknown>(key: string, callback: BroadcastListener<U>, options?: { signal?: AbortSignal }): Unsubscribe {
    const adapter = getBroadcastAdapter()
    const signal = options?.signal
    if (signal?.aborted) return unsubscribeOf(() => {})
    const listening = adapter.subscribe(key, (serialized, info) => {
      if (signal?.aborted) return
      const data = decodePublish<U>(serialized)
      callStaticListener(callback, data, makePublishInfo(key, info.seq, info.timestamp))
    })
    return removedOnAbort(listening, signal)
  },
  publishBinary(key: string, data: Uint8Array): ChannelPublishAck | Promise<ChannelPublishAck> {
    const adapter = getBroadcastAdapter()
    assertPublishFitsPage(data)
    // Clear any request context once so broadcast subscribers never see the publisher's.
    return receiptOf(
      key,
      restoreContext(null, () => adapter.publishBinary(key, data)),
    )
  },
  /** As `subscribe()`, for binary publishes. */
  subscribeBinary(key: string, callback: BroadcastBinaryListener, options?: { signal?: AbortSignal }): Unsubscribe {
    const adapter = getBroadcastAdapter()
    const signal = options?.signal
    if (signal?.aborted) return unsubscribeOf(() => {})
    const listening = adapter.subscribeBinary(key, (data, info) => {
      if (signal?.aborted) return
      // Give the listener its own bytes so it can mutate or transfer them.
      callStaticListener(callback, new Uint8Array(data), makePublishInfo(key, info.seq, info.timestamp))
    })
    return removedOnAbort(listening, signal)
  },
}

/** Decodes a text publish using the subscriber's data type. */
function decodePublish<T>(serialized: string): ChannelData<T> {
  return parse(serialized) as ChannelData<T>
}

/** Reports failures from static broadcast listeners, which have no channel to abort. */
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

function reportStaticListenerError(err: unknown): void {
  if (!(err instanceof Abort)) handleCallbackBug(err)
}

function settleAll(waiting: Set<Outcome>, outcome: true | Error): void {
  for (const opened of waiting) opened.settle(outcome)
  waiting.clear()
}

/** Removes the subscription on abort and settles a pending `opened` when it is removed. */
function removedOnAbort({ unsubscribe, opened }: Listening, signal: AbortSignal | undefined): Unsubscribe {
  const outcome = opened && new Outcome(opened)
  let current: (() => void) | undefined = unsubscribe
  const remove = () => {
    const pending = current
    current = undefined
    signal?.removeEventListener('abort', remove)
    // Settle removal before the transport can reject the pending subscription.
    if (opened) {
      assert(outcome)
      outcome.settle(opened.failure ?? true)
    }
    pending?.()
  }
  signal?.addEventListener('abort', remove, { once: true })
  if (signal?.aborted) remove()
  return unsubscribeOf(remove, outcome)
}
