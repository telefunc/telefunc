export { Broadcast, BroadcastChannel, ServerBroadcast }
export type { BroadcastPublishBody }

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
import type { ChannelMux } from './ChannelMux.js'
import { ServerChannel } from './ServerChannel.js'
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
import { assert, assertUsage } from '../../../utils/assert.js'
import {
  admitPublish,
  fitsPublish,
  hold,
  letGo,
  maxPendingBytesOf,
  PublishBody,
  queueMemory,
  type MemoryHolder,
} from './channelMemory.js'
import { isPromise } from '../../../utils/isPromise.js'
import { Listeners, type Registration } from '../../../utils/Listeners.js'
import { ChannelClosedError, ChannelOverflowError } from '../channelErrors.js'
import { createDeferred } from '../../../utils/createDeferred.js'
import { unrefTimer } from '../../../utils/unrefTimer.js'
import { ACK_STATUS, encode, type AckResultStatus } from '../../wire/frame.js'
import { TAG, WIRE_ERROR_CODE, type WireErrorCode } from '../../wire/tags.js'
import type { ChannelDataFrame } from '../../wire/frame.js'
import type { WirePublishInfo } from '../../wire/publishInfo.js'
import { LossyDelivery } from './LossyDelivery.js'
import type { IndexedPeer } from './IndexedPeer.js'
import type { AttachState, Want } from '../../wire/payloads.js'
import { assertIsNotBrowser } from '../../../utils/assertIsNotBrowser.js'
import { Abort } from '../../../node/server/Abort.js'
import type { EndingFrame } from '../ChannelLifecycle.js'
assertIsNotBrowser()

const SERVER_BROADCAST_BRAND: unique symbol = Symbol.for('ServerBroadcast')
const NOT_EVEN_NEWEST = 'the server could not hold even the newest message for its client'
const FELL_BEHIND = 'its client fell behind what the server holds for it; `lossy: true` lets it skip to the newest'
const NOT_IN_EFFECT =
  'Broadcast closed: its client subscribed, then made a telefunction call that ended before the subscription took effect'
const NOT_IN_EFFECT_IN_TIME =
  'Broadcast closed: its subscription did not take effect within `connectTtl` of a telefunction call its client made after subscribing'

type SubscriptionState =
  | { status: 'none' }
  | { status: 'opening'; unsubscribe?: () => void }
  | { status: 'active'; unsubscribe: () => void }

const NO_SUBSCRIPTION = { status: 'none' } as const
type Subscription = { state: SubscriptionState; waiting: Set<Outcome> }

class BroadcastPublishBody extends PublishBody {
  constructor(
    readonly kind: 'text' | 'binary',
    frame: Uint8Array<ArrayBuffer>,
  ) {
    super(frame)
  }
}

type PublishState =
  | { status: 'first-attach'; queued: BroadcastPublishBody[]; overflow?: string }
  | { status: 'attached'; overflow?: string }
  | { status: 'disconnected'; replayPeer: IndexedPeer; overflow?: string }
  | { status: 'abort-owed'; peer: IndexedPeer | null; queued?: BroadcastPublishBody[]; overflow?: string }
  | { status: 'ended'; queued?: BroadcastPublishBody[] }

class ServerBroadcast<T = unknown> extends ServerChannel implements MemoryHolder {
  readonly [SERVER_BROADCAST_BRAND] = true
  /** @see ChannelShield in ../channel.ts — broadcast only validates incoming
   *  publishes from clients (the `data` direction). The `ack` slot is unused: publish
   *  receipts are server-generated, not client-supplied. */
  declare readonly [TELEFUNC_SHIELDS]: {
    data: ChannelData<T>
    ack: unknown
  }
  readonly key: string

  private readonly broadcastListeners = new Listeners<BroadcastListener<T>>()
  private readonly broadcastBinaryListeners = new Listeners<BroadcastBinaryListener>()
  private adapter: BroadcastAdapter | null = null
  private originRequest: Request | undefined
  private readonly textSubscription: Subscription = { state: NO_SUBSCRIPTION, waiting: new Set() }
  private readonly binarySubscription: Subscription = { state: NO_SUBSCRIPTION, waiting: new Set() }
  private publishes: PublishState = { status: 'first-attach', queued: [] }
  /** The page's want it applied last: which of the key's publishes go to the page. */
  private pageWant: Readonly<Want> = { version: 0, text: false, binary: false }

  /** Past what its wire takes to confirm, a newer publish replaces those waiting, on the way to its page and on the page's
   *  way up. */
  readonly lossy: boolean
  private readonly lossyPublishes: LossyDelivery<PublishBody> | null

  constructor(opts: BroadcastChannelOptions) {
    super()
    const { key, lossy = false } = opts
    assertUsage(typeof lossy === 'boolean', "`new BroadcastChannel()`'s `lossy` should be a boolean")
    this.key = key
    this.lossy = lossy
    this.lossyPublishes = lossy
      ? new LossyDelivery({
          peer: () => this.peer,
          replay: () => this._replayBuffer,
          hand: (body) => {
            const peer = this.publishes.status === 'disconnected' ? this.publishes.replayPeer : this.peer
            assert(peer)
            peer.sendPublish(body)
          },
          hold: (body) => hold(this, body),
          letGo: (body) => letGo(this, body),
          dropReplaceable: () => this.dropUnhanded(),
          // A broadcast's publishes count against no credit.
          outOfCredit: () => false,
          bytes: (body) => body.frame.byteLength,
        })
      : null
  }

  /** The calls waiting for its page's want to take effect, which go on once it does or the broadcast ends. */
  private readonly callWaits = new Set<() => void>()

  static isServerBroadcast(value: unknown): value is ServerBroadcast {
    return value !== null && typeof value === 'object' && SERVER_BROADCAST_BRAND in value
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
    return broadcastMessages<ChannelData<T>>(this, options, queueMemory())
  }

  /** In effect once it is registered with its backend. */
  subscribe(callback: BroadcastListener<T>, options: { signal?: AbortSignal } = {}): Unsubscribe {
    return this.addSubscriber(this.broadcastListeners, false, callback, options)
  }

  publishBinary(data: Uint8Array): Promise<ChannelPublishAck> {
    const ret = this.lifecycle.trackAck(Promise.resolve(this.publishBinaryBroadcast(data)))
    ret.catch(() => {})
    return ret
  }

  subscribeBinary(callback: BroadcastBinaryListener, options: { signal?: AbortSignal } = {}): Unsubscribe {
    return this.addSubscriber(this.broadcastBinaryListeners, true, callback, options)
  }

  /** Its `opened` settles as a page's does: once it is registered with its backend, or once it is removed, with the end
   *  as known then where the close callbacks were called; one still registered rejects where the broadcast ends first.
   *  One added to an ended broadcast never takes effect. */
  private addSubscriber<L>(
    listeners: Listeners<L>,
    binary: boolean,
    callback: L,
    options: { signal?: AbortSignal },
  ): Unsubscribe {
    if (options.signal?.aborted) return unsubscribeOf(() => {})
    if (this._phase === 'ended') return neverOpened(this.endError())
    const { state, waiting } = binary ? this.binarySubscription : this.textSubscription
    const outcome = new Outcome()
    // Both before the backend starts: it may deliver a message before its subscribe returns, to which a listener may end
    // the broadcast, which settles what waits with that end.
    if (state.status === 'active') outcome.settle(true)
    else waiting.add(outcome)
    const remove = listeners.add(callback, {
      ...options,
      onRemove: () => {
        // Removed, it can no longer take effect: once its close callbacks were called, that is the end as known now.
        waiting.delete(outcome)
        outcome.settle(this.lifecycle.closeFired ? this.endError() : true)
        this.unsubscribeUnusedBroadcasts()
      },
    })
    if (binary) this.subscribeBinaryBroadcast()
    else this.subscribeBroadcast()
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

  // What the publish carries is the broadcast's to hold, so its request holds only the room for its answer.
  _onPeerPublishAckReqMessage(text: string, seq: number): Promise<void> {
    return this.answerHeld(seq, 0, () => this.dispatchPublishAckReq(text, seq))
  }

  _onPeerPublishBinaryAckReqMessage(data: Uint8Array, seq: number): Promise<void> {
    return this.answerHeld(seq, 0, () => this.dispatchPublishBinaryAckReq(data, seq))
  }

  /** `listeners`: the ones a publish made now reaches, also one added while it's delivered, as a server subscriber is. */
  private deliverBroadcastMessage(
    serialized: string,
    rawInfo: WirePublishInfo,
    delivery: BroadcastDelivery | undefined,
    listeners: Iterable<Registration<BroadcastListener<T>>>,
  ): void {
    // Decoded once, for the first server listener: the pages are sent the wire body as it came.
    let decoded: { data: ChannelData<T>; info: ChannelPublishInfo } | undefined
    for (const { listener } of listeners) {
      if (!listener) continue
      decoded ??= {
        data: decodePublish<T>(serialized),
        info: makePublishInfo(this.key, rawInfo.seq, rawInfo.timestamp),
      }
      if (this.callListener(listener, decoded.data, decoded.info)) return
    }
    if (!this.takesPublish(this.pageWant.text)) return this.endOverflowed()
    const body = bodyOf('text', encode.publish, serialized, rawInfo, delivery, this.owner, this.replaceIn)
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
      // A copy of its own, which a Node.js Buffer's slice() isn't: a listener may write into it or transfer its buffer.
      if (this.callListener(listener, new Uint8Array(data), info)) return
    }
    if (!this.takesPublish(this.pageWant.binary)) return this.endOverflowed()
    const body = bodyOf('binary', encode.publishBinary, data, rawInfo, delivery, this.owner, this.replaceIn)
    this.forwardPublish(body)
  }

  /** Calls `listener` with a publish; true where it threw `Abort`, which aborts the channel, so the rest get none. */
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

  /** Whether a publish of the kind its page subscribed to (`subscribed`) is the page's. One made after its close began
   *  is not, and costs it nothing: this is asked before the body is made, which admits it against the budget. */
  private takesPublish(subscribed: boolean): boolean {
    return subscribed && this._phase === 'open'
  }

  private forwardPublish(body: BroadcastPublishBody): void {
    const state = this.publishes
    if (state.status === 'ended') return
    if (state.overflow !== undefined) return this.endOverflowed()
    if (!fitsPublish(body)) return this.overflow(this.lossy ? NOT_EVEN_NEWEST : FELL_BEHIND, this.owner)
    if (state.status === 'first-attach') {
      if (this.lossy) this.dropBeforeAttach()
      state.queued.push(body)
      hold(this, body)
      if (this.heldBytes > maxPendingBytesOf()) {
        this.dropBeforeAttach()
        this.overflow(this.lossy ? NOT_EVEN_NEWEST : FELL_BEHIND, this.owner)
      }
      return
    }
    const peer = state.status === 'disconnected' ? state.replayPeer : this.peer
    assert(peer)
    if (this.lossyPublishes) return this.lossyPublishes.send(body)
    peer.sendPublish(body)
    const most = maxPendingBytesOf()
    if (this.heldBytes > most) this.shed(most, this.owner)
  }

  private dropBeforeAttach(): BroadcastPublishBody[] | undefined {
    const state = this.publishes
    if (state.status === 'attached' || state.status === 'disconnected') return
    const queued = state.queued
    if (!queued?.length) return
    state.queued = []
    for (const body of queued) letGo(this, body)
    return queued
  }

  override close(opts?: ChannelCloseOptions): Promise<ChannelCloseResult> {
    this.endOverflowed()
    return super.close(opts)
  }

  /** @internal */
  override _stopSending(): void {
    super._stopSending()
    this.lossyPublishes?.flush()
  }

  override abort(abortValue?: unknown, message?: string): void {
    this.endOverflowed()
    super.abort(abortValue, message)
  }

  protected override onPageHas(lastSeq: number, heldMs?: number): void {
    super.onPageHas(lastSeq, heldMs)
    this.lossyPublishes?.mayGo()
  }

  /** A reliable broadcast's publishes go ahead of its ABORT, as a channel's reliable sends do; a lossy one's go, with
   *  what it held for its first attach. */
  protected override onAbortOwed(): void {
    const state = this.publishes
    assert(state.status !== 'ended' && state.status !== 'abort-owed')
    this.publishes = {
      status: 'abort-owed',
      peer: this.peer,
      queued: state.status === 'first-attach' ? state.queued : undefined,
      overflow: state.overflow,
    }
    if (!this.lossy) return
    this.dropBeforeAttach()
    super.onAbortOwed()
  }

  /** Its publishes that no wire has taken go, unless it ended: its replay is then what its page reads. */
  protected override dropUnhanded(): void {
    if (this._phase === 'ended') return
    this.dropBeforeAttach()
    if (this.peer) this.peer.dropUnhanded()
    else this._replayBuffer?.dropNewestPublishes(this.unhanded())
  }

  /** Where `holder` is a lossy page of this publish's key, on its object, subscribed to its kind, it lets go of what the
   *  publish replaces; one that is closing, which the publish doesn't reach, of all that waits for its wire but its
   *  newest. */
  private readonly replaceIn = (holder: MemoryHolder, body: PublishBody): void => {
    if (!ServerBroadcast.isServerBroadcast(holder) || !holder.lossyPublishes || holder.key !== this.key) return
    if (holder.owner !== this.owner) return
    assert(body instanceof BroadcastPublishBody)
    const subscribed = holder.pageWant[body.kind]
    if (holder.takesPublish(subscribed)) holder.lossyPublishes.letWaitingGo()
    else if (subscribed && holder._phase === 'closing') holder.keepOnlyNewest()
  }

  /** What waits for its wire goes but its newest. */
  private keepOnlyNewest(): void {
    if (this.peer) this.peer.dropUnhandedButNewest()
    else this._replayBuffer?.dropBeforeNewestPublish(this.unhanded())
  }

  /** How many of its newest publishes no wire has: all of them while it has no wire. Ended, those of the wire its page
   *  reads its abort on. */
  private unhanded(): number {
    const peer = this.publishes.status === 'abort-owed' ? this.publishes.peer : this.peer
    return peer?.unhanded() ?? Number.POSITIVE_INFINITY
  }

  /** Its newest publish, where no wire has that yet: before its first attach, the newest it holds for that. */
  get newestUnhanded(): PublishBody | undefined {
    if (this._phase === 'ended' || !this._replayBuffer) return undefined
    return (
      this.lossyPublishes?.held ??
      (this.publishes.status === 'first-attach' ? this.publishes.queued.at(-1) : undefined) ??
      (this.unhanded() === 0 ? undefined : this._replayBuffer.newestPublish())
    )
  }

  override _registerChannel(mux?: ChannelMux, request?: Request): void {
    this.originRequest = request
    super._registerChannel(mux)
  }

  /** The request whose server its page is on: its wire's, or the call's that carried it. */
  private get ownerRequest(): Request | undefined {
    return this.wireRequest ?? this.originRequest
  }

  private get owner(): string | undefined {
    return this.adapter?.ownerOf?.(this.ownerRequest)
  }

  /** `MemoryHolder`: its page gets every publish, so where it would miss one no wire has, the channel ends: from that gap
   *  on everything goes, receipts too, and its page reads on up to the gap and no further. A lossy one holds no publish
   *  waiting but its newest once its page confirmed a rate, so it ends only at 0, where not even that fits. The bytes
   *  go at once and the channel ends after the call that cut it (`overflow`). Ended by its abort, it is cut the same
   *  way, and the overflow takes the abort's place; the abort alone needs no memory, so without a gap it ends as it was
   *  going to. */
  shed(toBytes: number, owner?: string): void {
    const replay = this._replayBuffer
    const state = this.publishes
    if (!replay || state.status === 'ended' || (this.lossy && toBytes > 0)) return
    if (toBytes === 0) this.lossyPublishes?.dispose()
    const queued = state.status === 'first-attach' || state.status === 'abort-owed' ? state.queued : undefined
    const canDropQueued = (queued?.length ?? 0) > (toBytes === 0 ? 0 : 1) && this.heldBytes > toBytes
    const gap = canDropQueued ? !!this.dropBeforeAttach() : replay.dropFromGap(toBytes, this.unhanded()) > 0
    const peer = state.status === 'abort-owed' ? state.peer : this.peer
    if (gap) {
      peer?.sender.dropWaitingFrom(peer.index, 'publish')
      this.dropPendingFrames()
    }
    if (toBytes === 0 && this._phase !== 'ended') this.overflow(NOT_EVEN_NEWEST, owner)
    else if (gap) this.overflow(FELL_BEHIND, owner)
  }

  /** What it held for its first attach goes with the frames it held for that. */
  protected override dropPendingFrames(): void {
    this.dropBeforeAttach()
    super.dropPendingFrames()
  }

  /** An answer past the gap would cross it: the channel ends first, and the publish it answers settles with that. */
  protected override sendAckRes(ackedSeq: number, result: string, status?: AckResultStatus): void {
    if (this.publishes.status !== 'ended' && this.publishes.overflow !== undefined) return this.endOverflowed()
    // As a channel's reliable send, it goes behind its lossy publishes that wait.
    this.lossyPublishes?.flush()
    super.sendAckRes(ackedSeq, result, status)
  }

  /** It ends after the call that cut it, so no close callback runs inside that call: at its next event (a delivery of its
   *  key, its heartbeat, its attach, its answer, its close running out, the app's `close()` or `abort()`), a microtask
   *  later at the latest. Only its own object can write to its page, so one cut for another `owner`'s publish waits for
   *  that event. */
  private overflow(why: string, owner: string | undefined): void {
    const state = this.publishes
    if (state.status === 'ended') return
    state.overflow ??= why
    if (owner === this.owner) queueMicrotask(() => this.endOverflowed())
  }

  private endOverflowed(): void {
    const state = this.publishes
    if (state.status === 'ended' || state.overflow === undefined) return
    if (this._phase !== 'ended') {
      this.endWithError(WIRE_ERROR_CODE.OVERFLOW, new ChannelOverflowError(`Broadcast closed: ${state.overflow}`))
    } else if (state.status === 'abort-owed') {
      this.publishes = { status: 'ended', queued: state.queued }
      this.replaceEnd(WIRE_ERROR_CODE.OVERFLOW, state.peer)
    }
  }

  /** Applies a want newer than the one it has: the wire and a call can each bring the page's. A closing one takes none,
   *  as it delivers nothing more, and an ended one would listen to its backend with nothing left to stop it. */
  protected override onPeerWant(want: Want): void {
    if (this._phase === 'open' && want.version > this.pageWant.version) this.applyPageWant(want)
  }

  private applyPageWant(want: Want): void {
    this.pageWant = want
    if (want.text) this.subscribeBroadcast(true)
    if (want.binary) this.subscribeBinaryBroadcast(true)
    // A page that reads none of its publishes any more would only drop those still waiting for its wire.
    if (!want.text && !want.binary) this.dropUnhanded()
    this.unsubscribeUnusedBroadcasts()
  }

  /** Tells the page its want is in effect, and the calls waiting for it, where both wanted kinds are registered with its
   *  backend already; else that waits for the backend (`whenListening`). A page that never asked for one has nothing to
   *  confirm. */
  override _confirmWant(): void {
    if (this.pageWant.version === 0 || !this.pageWantInEffect()) return
    this.peer?.sendWanted(this.pageWant.version)
    for (const goOn of this.callWaits) goOn()
    this.callWaits.clear()
  }

  private pageWantInEffect(): boolean {
    const { text, binary } = this.pageWant
    return (
      (!text || this.textSubscription.state.status === 'active') &&
      (!binary || this.binarySubscription.state.status === 'active')
    )
  }

  /** The call waits until the want it carries is in effect, or the broadcast ended. Where the call's request goes first
   *  (its page left, or aborted the call), or the call waited `waitAtMost` (`connectTtl`), the broadcast ends now with an
   *  error its page reads: its telefunction runs without the subscription. */
  override _applyCallWant(want: Want, callAborted: AbortSignal, waitAtMost: number): Promise<void> | undefined {
    this.onPeerWant(want)
    this._confirmWant()
    // A want a closing broadcast didn't take never takes effect: the call runs once the broadcast ended.
    if (want.version > this.pageWant.version) return this.closed.then(() => {})
    return this.pageWantInEffect() ? undefined : this.inEffectOrEnded(callAborted, waitAtMost)
  }

  /** Every way the wait ends comes past its `await`, which drops its timer and abort listener. */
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
    if (state.status !== 'none') state.unsubscribe?.()
  }

  // Send queued publishes for the kinds the page still wants before sending its other buffered frames.
  protected override sendHeldForAttach(peer: IndexedPeer): void {
    const held = this.dropBeforeAttach()
    if (this._phase !== 'ended') {
      const state = this.publishes
      assert(state.status !== 'ended' && state.status !== 'abort-owed')
      this.publishes = { status: 'attached', overflow: state.overflow }
    }
    if (held) for (const body of held) if (this.pageWant[body.kind]) peer.sendPublish(body)
  }

  override _attachPeer(peer: IndexedPeer, state?: AttachState): void {
    const publishes = this.publishes
    if (publishes.status === 'abort-owed' && this._phase === 'ended') publishes.peer = peer
    // A reconnect's want can send new publishes directly to its new peer.
    if (publishes.status === 'disconnected') this.publishes = { status: 'attached', overflow: publishes.overflow }
    super._attachPeer(peer, state)
    this.endOverflowed()
  }

  override _acknowledge(): void {
    super._acknowledge()
    this.endOverflowed()
  }

  /** @internal Its page needs nothing more of it: no overflow can take the abort's place, and it lets go of the wire. */
  override _release(): void {
    this.originRequest = undefined
    super._release()
    this.publishes = { status: 'ended' }
  }

  /** A wire that closed has none of its publishes: once ended, its page away is cut as an open one's (`unhanded`). */
  override _onPeerDisconnect(peer: IndexedPeer, reconnectTimeout: number): void {
    const state = this.publishes
    if (state.status === 'abort-owed' && state.peer?.sender === peer.sender) state.peer = null
    const attached = this.peer
    if (state.status === 'attached' && attached?.sender === peer.sender) {
      this.publishes = { status: 'disconnected', replayPeer: attached, overflow: state.overflow }
    }
    super._onPeerDisconnect(peer, reconnectTimeout)
  }

  /** What it held for its first attach goes with the rest it buffered: an error ends it without them. */
  protected override endWithError(reason: WireErrorCode, err: Error): void {
    if (this._phase !== 'ended') this.dropBeforeAttach()
    super.endWithError(reason, err)
  }

  /** Its close running out is an event that ends one that was cut with why, in the timeout's place. */
  override _sendEnding(frame: EndingFrame): void {
    const state = this.publishes
    if (frame.kind === 'timedOut' && state.status !== 'ended' && state.overflow !== undefined) {
      return this.endOverflowed()
    }
    super._sendEnding(frame)
  }

  override _finalize(err: Error | undefined): void {
    if (this.endsPageGone) this.dropBeforeAttach()
    this.lossyPublishes?.dispose()
    const state = this.publishes
    if (state.status !== 'abort-owed') {
      this.publishes = { status: 'ended', queued: state.status === 'first-attach' ? state.queued : undefined }
    }
    this.stopSubscription(this.textSubscription)
    this.stopSubscription(this.binarySubscription)
    super._finalize(err)
    // What waits gets the end: one its close callbacks removed or added too.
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

  private subscribeBroadcast(forPage = false): void {
    const listeners = this.broadcastListeners
    this.startListening(this.textSubscription, listeners, forPage, () =>
      this.broadcastAdapter().subscribe(
        this.key,
        (serialized, info, delivery) => this.deliverBroadcastMessage(serialized, info, delivery, listeners.live()),
        this.ownerRequest,
        {
          snapshot: () => {
            const snapshot = listeners.list()
            return (serialized, info, delivery) => this.deliverBroadcastMessage(serialized, info, delivery, snapshot)
          },
        },
      ),
    )
  }

  private subscribeBinaryBroadcast(forPage = false): void {
    const listeners = this.broadcastBinaryListeners
    this.startListening(this.binarySubscription, listeners, forPage, () =>
      this.broadcastAdapter().subscribeBinary(
        this.key,
        (data, info, delivery) => this.deliverBroadcastBinaryMessage(data, info, delivery, listeners.live()),
        this.ownerRequest,
        {
          snapshot: () => {
            const snapshot = listeners.list()
            return (data, info, delivery) => this.deliverBroadcastBinaryMessage(data, info, delivery, snapshot)
          },
        },
      ),
    )
  }

  private startListening<L>(
    subscription: Subscription,
    listeners: Listeners<L>,
    forPage: boolean,
    subscribe: () => Listening,
  ): void {
    if (subscription.state.status !== 'none') return
    // A backend can deliver a publish synchronously, so mark the subscription as opening before calling it.
    const opening: SubscriptionState = { status: 'opening' }
    subscription.state = opening
    let started: Listening
    try {
      started = subscribe()
    } catch (err) {
      const error = err instanceof Error ? err : new Error(String(err))
      if (forPage) {
        void this.whenListening(subscription, opening, Outcome.failed(error))
        return
      }
      if (subscription.state === opening) subscription.state = NO_SUBSCRIPTION
      settleAll(subscription.waiting, error)
      listeners.clear()
      throw err
    }
    if (subscription.state !== opening) return started.unsubscribe()
    opening.unsubscribe = started.unsubscribe
    if (started.opened) {
      void this.whenListening(subscription, opening, started.opened)
      return
    }
    subscription.state = { status: 'active', unsubscribe: started.unsubscribe }
    settleAll(subscription.waiting, true)
  }

  private async whenListening(
    subscription: Subscription,
    opening: SubscriptionState & { status: 'opening' },
    opened: Outcome,
  ): Promise<void> {
    try {
      await opened.promise
    } catch (err) {
      if (subscription.state !== opening) return
      handleCallbackBug(err)
      return this.endWithError(WIRE_ERROR_CODE.NOT_IN_EFFECT, err instanceof Error ? err : new Error(String(err)))
    }
    if (subscription.state !== opening) return
    assert(opening.unsubscribe)
    subscription.state = { status: 'active', unsubscribe: opening.unsubscribe }
    settleAll(subscription.waiting, true)
    this._confirmWant()
  }

  private publishBroadcast(serialized: string): ChannelPublishAck | Promise<ChannelPublishAck> {
    return receiptOf(this.key, this.broadcastAdapter().publish(this.key, serialized))
  }

  private publishBinaryBroadcast(data: Uint8Array): ChannelPublishAck | Promise<ChannelPublishAck> {
    return receiptOf(this.key, this.broadcastAdapter().publishBinary(this.key, data))
  }

  private async dispatchPublishAckReq(serialized: string, seq: number): Promise<void> {
    try {
      const validateData = this._validators.get('data')
      const verdict = validateData ? validateData(parse(serialized)) : true
      // `shield-error` status lets the client reject its `publish()` promise with a branded
      // ShieldValidationError — same identity every other shield-fail surface produces.
      if (verdict !== true) return this.sendAckRes(seq, verdict, ACK_STATUS.SHIELD_ERROR)
      const receipt = await this.publishBroadcast(serialized)
      this.sendAckRes(seq, stringify(receipt))
    } catch (err) {
      this.answerFailed(seq, err)
    }
  }

  private async dispatchPublishBinaryAckReq(data: Uint8Array, seq: number): Promise<void> {
    try {
      const result = await this.publishBinaryBroadcast(data)
      this.sendAckRes(seq, stringify(result))
    } catch (err) {
      this.answerFailed(seq, err)
    }
  }
}

/** Public surface of a `BroadcastChannel` instance — same shape `Channel` uses to hide internal
 *  `_methods` from autocomplete on user-facing `chat.` etc. The underlying class is `ServerBroadcast`. */
type BroadcastChannel<T = unknown> = {
  readonly key: string
  readonly id: string
  readonly isClosed: boolean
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
  publish(data: ChannelData<T>): Promise<ChannelPublishAck>
  /** Receive `(data, info)` for each publish to the key. `opened` resolves once the subscription is registered with the
   *  broadcast backend, or once you remove it while the channel is open (on Cloudflare, other locations see it once KV
   *  propagates: https://telefunc.com/stream/cloudflare#delivery-guarantees). While the backend is unreachable, `opened`
   *  waits, and where the backend gives it up, the broadcast ends: with its error on the server, and on its page with a
   *  `ChannelClosedError` that says its subscription didn't take effect. A telefunction the page calls after `subscribe()`
   *  runs once the subscription is registered, or once the broadcast ended.
   *
   *  https://telefunc.com/channel#chat-example */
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
  /**
   * Where only the newest message matters: a client that keeps up gets every message, and one that falls behind skips
   * to the newest, with `info.seq` jumping over what it skipped. This channel's client skips whoever publishes, while a
   * client of the same key without it gets every message, or its channel closes with `ChannelOverflowError` past what
   * the server holds for it.
   *
   * https://telefunc.com/channel#broadcastchannel-methods
   *
   * @default false
   */
  lossy?: boolean
}

const BroadcastChannel = ServerBroadcast as {
  new <T = unknown>(opts: BroadcastChannelOptions): BroadcastChannel<T>
}

function bodyOf<T>(
  kind: 'text' | 'binary',
  encodeBody: (data: T, info: WirePublishInfo) => Uint8Array<ArrayBuffer>,
  data: T,
  info: WirePublishInfo,
  delivery: BroadcastDelivery | undefined,
  owner: string | undefined,
  replace: (holder: MemoryHolder, body: PublishBody) => void,
): BroadcastPublishBody {
  let body = delivery?.body
  if (!body) {
    body = new BroadcastPublishBody(kind, encodeBody(data, info))
    admitPublish(body, owner, replace)
    if (delivery) delivery.body = body
  }
  return body
}

/** The adapter's receipt as the public one, carrying its key like a subscriber's `info`. */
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
    return receiptOf(key, adapter.publish(key, serialized))
  },
  /** Receive `(data, info)` for each publish to `key`. `opened` resolves once the subscription is registered with the
   *  broadcast backend, or once you remove it (on Cloudflare, other locations see it once KV propagates:
   *  https://telefunc.com/stream/cloudflare#delivery-guarantees). */
  subscribe<U = unknown>(key: string, callback: BroadcastListener<U>, options?: { signal?: AbortSignal }): Unsubscribe {
    const adapter = getBroadcastAdapter()
    if (options?.signal?.aborted) return unsubscribeOf(() => {})
    const listening = adapter.subscribe(key, (serialized, info) => {
      const data = decodePublish<U>(serialized)
      callStaticListener(callback, data, makePublishInfo(key, info.seq, info.timestamp))
    })
    return removedOnAbort(listening, options?.signal)
  },
  publishBinary(key: string, data: Uint8Array): ChannelPublishAck | Promise<ChannelPublishAck> {
    const adapter = getBroadcastAdapter()
    return receiptOf(key, adapter.publishBinary(key, data))
  },
  /** As `subscribe()`, for binary publishes. */
  subscribeBinary(key: string, callback: BroadcastBinaryListener, options?: { signal?: AbortSignal }): Unsubscribe {
    const adapter = getBroadcastAdapter()
    if (options?.signal?.aborted) return unsubscribeOf(() => {})
    const listening = adapter.subscribeBinary(key, (data, info) => {
      // A copy of its own, as a `BroadcastChannel` listener gets.
      callStaticListener(callback, new Uint8Array(data), makePublishInfo(key, info.seq, info.timestamp))
    })
    return removedOnAbort(listening, options?.signal)
  },
}

/** A text publish's data, as its publisher's `stringifyValue()` gave it: typed by the key's subscriber. */
function decodePublish<T>(serialized: string): ChannelData<T> {
  return parse(serialized) as ChannelData<T>
}

/** Reports a listener's error as a channel listener's is, but an Abort: there is no channel to close. */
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

/** Unsubscribes once `signal` aborts, at once if it aborted while subscribing, or when the returned function runs; its
 *  `opened` resolves once the subscription is in effect or removed, and rejects where its backend failed it first. */
function removedOnAbort({ unsubscribe, opened, removed }: Listening, signal: AbortSignal | undefined): Unsubscribe {
  const outcome = opened && new Outcome(opened)
  let current: (() => void) | undefined = unsubscribe
  const remove = () => {
    const pending = current
    current = undefined
    signal?.removeEventListener('abort', remove)
    // Ahead of the transport's remover, which may fail the wait it abandons.
    outcome?.settle(opened?.failure ?? true)
    pending?.()
  }
  // Off `signal` once the adapter removed the subscription itself, as when the app removes it.
  signal?.addEventListener('abort', remove, { once: true, signal: removed })
  if (signal?.aborted) remove()
  return unsubscribeOf(remove, outcome)
}
