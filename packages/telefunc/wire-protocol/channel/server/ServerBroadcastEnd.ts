export { ServerBroadcastEnd }
export type { BroadcastEndOwner }

import { ServerChannel } from './ServerChannel.js'
import { stringify } from '@brillout/json-serializer/stringify'
import { assert } from '../../../utils/assert.js'
import { getOrCreate } from '../../../utils/getOrCreate.js'
import type { IndexedPeer } from './IndexedPeer.js'
import { channelMemory, type PublishBody } from './channelMemory.js'
import { LossyStream } from '../LossyStream.js'
import { EVERY_STREAM } from '../ownStream.js'
import { ChannelClosedError, ChannelOverflowError } from '../channelErrors.js'
import { isShieldValidationError } from '../../../shared/ShieldValidationError.js'
import { ACK_STATUS, type AckResultStatus } from '../../wire/frame.js'
import { TAG, WIRE_ERROR_CODE, type WireErrorCode } from '../../wire/tags.js'
import type { BroadcastKind, AttachState, Want } from '../../wire/payloads.js'
import type { ChannelCloseOptions, ChannelCloseResult } from '../channel.js'
import type { EndingFrame } from '../ChannelLifecycle.js'
import { createDeferred } from '../../../utils/createDeferred.js'
import { isPromise } from '../../../utils/isPromise.js'
import { unrefTimer } from '../../../utils/unrefTimer.js'
import { inRequestScope } from './requestScope.js'

const NOT_EVEN_NEWEST = 'the server could not hold even the newest message for its client'
const FELL_BEHIND =
  'its client fell behind what the server holds for it; a publish with `lossy: true` lets it drop older queued messages'
const NOT_IN_EFFECT =
  'Broadcast closed: its client subscribed, then made a telefunction call that ended before the subscription took effect'
const NOT_IN_EFFECT_IN_TIME =
  'Broadcast closed: its subscription did not take effect within `connectTtl` of a telefunction call its client made after subscribing'

/** What a page's publishes, subscriptions and attaches go to. */
type BroadcastEndOwner = {
  /** What it returns answers the page's `publish()`. */
  _onPagePublish(serialized: string): unknown
  _onPagePublishBinary(data: Uint8Array): unknown
  /** The page subscribes or unsubscribes `kind`, and declares both at each attach and in
   *  each call it makes while the server hasn't confirmed them. The page learns it is in
   *  effect, and such a call goes on, once what it returns settles; where that rejects,
   *  the broadcast ends with the page told its subscription didn't take effect. */
  _onPageSubscription?(kind: BroadcastKind, on: boolean): Promise<void> | void
  /** What the page wants beyond the two kinds (`Want`'s `parts`), declared
   *  and confirmed as they are. */
  _onPageWantParts?(parts: unknown): Promise<void> | void
  /** Each attach of the page while the channel is open, after the page's subscriptions applied. */
  _onPageAttach?(): void
  /** Whether its page reads the publishes of `stream`; without one, whether it
   *  reads any. Left out, it reads them all. */
  _pageReads?(stream?: string): boolean
  /** No lossy publish of `stream` waits for its page any more: its wire
   *  took them, or they were let go. */
  _onLossyDrained?(stream: string): void
}

/** The server end of a page's `ClientBroadcast`: a channel to that page, which also takes
 *  the page's publishes and subscriptions, and delivers publishes to it. */
class ServerBroadcastEnd extends ServerChannel {
  private owner: BroadcastEndOwner | null = null
  /** The page's channel on the wire it last attached on: a publish while the page is away
   *  joins the replay through it, as one a silently dead wire lost does. */
  private lastPeer: IndexedPeer | null = null
  /** Why `shed` ended it, which its page has yet to learn: see `shed`. */
  private overflowed: string | null = null
  /** Its abort, owed to its page: an overflow takes its place where its page would miss a
   *  message (`shed`), and goes `on` the page's channel on the wire it reads. */
  private abortOwed: { on: IndexedPeer | null } | null = null
  /** Its lossy publishes that wait for its page's path, a mailbox per stream, while one waits. */
  private readonly lossyStreams = new Map<string, LossyStream<PublishBody>>()
  /** The stream of its newest lossy publish. */
  private newestLossyStream: string | null = null
  /** The publishes its page wanted before its first attach (a call of the page's brought
   *  the want): that attach sends those its page still wants, ahead of the close where
   *  the broadcast closed meanwhile, as a plain channel does. */
  private beforeAttach: PublishBody[] = []
  /** The page's want it applied last: which of its publishes the page reads. */
  private pageWant: Readonly<Want> = { version: 0, text: false, binary: false }
  /** Whether `pageWant` is in effect: what its owner returned for it settled. */
  private pageWantInEffect = true
  /** The calls waiting for its page's want to take effect, which go on
   *  once it does or the broadcast ends. */
  private readonly callWaits = new Set<() => void>()

  /** The call whose Cloudflare session applies the page's subscriptions. */
  private get carriedBy(): Request | undefined {
    const { attachment } = this
    if (attachment.tag === 'local' || attachment.tag === 'released') return undefined
    return attachment.reg.request
  }

  setOwner(owner: BroadcastEndOwner): void {
    this.owner = owner
  }

  get isAttached(): boolean {
    return this.peer !== null
  }

  /** Whether a lossy publish of `stream` waits for its page's path. */
  holdsLossy(stream: string): boolean {
    return (this.lossyStreams.get(stream)?.held ?? null) !== null
  }

  /** Ends its page's wire, as a frame that breaks the protocol does. */
  terminateWire(): void {
    this.peer?.sender.terminate()
  }

  /** @internal Its close waits for `promise`, as for an ack's answer. */
  trackAck<T>(promise: Promise<T>): Promise<T> {
    return this.lifecycle.trackAck(promise)
  }

  /** @internal A callback's `Abort` aborts the channel: true where `err` is one. */
  _handleCallbackError(err: unknown): boolean {
    return this.lifecycle.handleCallbackError(err)
  }

  /** A publish to its page, never refused, and held while the page is away. Where
   *  admitting this body or one before it cut the channel, it ends now and sends nothing,
   *  and the subscribers after it still get theirs. A lossy one the subscribers before it
   *  left no room for first takes the place of what it replaces here, then every page
   *  lets go of what it can do without. Where the server still can't hold it for the
   *  page, the page ends as one that missed it. */
  deliver(body: PublishBody): void {
    if (this.overflowed !== null) return this.endOverflowed()
    if (!body.fits()) {
      if (body.lossy && body.stream !== null) this.replaceSuperseded(body.stream)
      if (!body.fits()) channelMemory.letGoKept()
      if (!body.fits()) return this.overflow(overflowReason(body))
    }
    const { stream } = body
    if (body.lossy && stream !== null) {
      this.newestLossyStream = stream
      return this.lossyStream(stream).send(body)
    }
    // A plain publish goes after the lossy ones waiting before it in its
    // stream, or in every stream.
    if (stream === EVERY_STREAM) this.eachLossy((lossy) => lossy.flush())
    else if (stream !== null) this.lossyStreams.get(stream)?.flush()
    this.forward(body)
    const most = channelMemory.maxChannelMemory()
    if (this._memory.heldBytes > most) this.shed(most)
  }

  /** @internal A publish of `bytes` its page doesn't get: it doesn't read `stream`,
   *    or began to close. Near the budget,
   *  a lossy one leaves a closing end of the stream only its newest
   *  (`replaceSuperseded`). One that another object cut ends now. */
  _passOver(stream: string, lossy: boolean, bytes: number): void {
    this.endOverflowed()
    if (lossy && channelMemory.nearBudget(bytes)) this.replaceSuperseded(stream)
  }

  /** @internal What it ended with. */
  _endError(): Error {
    return this.endError()
  }

  /** Its subscription failed for good: it ends with `err` on the server, and on its page
   *  with a `ChannelClosedError` that says its subscription didn't take effect. */
  endNotInEffect(err: Error): void {
    this.endWithError(WIRE_ERROR_CODE.NOT_IN_EFFECT, err)
  }

  /** Its backend ended its subscription for good: it ends with `err` on the server,
   *  and on its page with a `ChannelClosedError` that says whether the subscription
   *  its page wants now had taken effect. */
  endSubscriptionFailed(err: Error): void {
    const tookEffect = this.pageWant.version > 0 && this.pageWantInEffect
    if (tookEffect) this.endWithError(WIRE_ERROR_CODE.ENDED, err)
    else this.endWithError(WIRE_ERROR_CODE.NOT_IN_EFFECT, err)
  }

  private forward(body: PublishBody): void {
    if (this.lastPeer) this.lastPeer.sendPublish(body)
    else this.holdBeforeAttach(body)
  }

  /** Holds a publish for the page's first attach, as its replay holds one for a page that
   *  is away: a lossy one takes the place of the newest held where that is a lossy one of
   *  its stream. Past `maxChannelMemory`, the stale lossy ones go, and where that isn't
   *  enough, all of them go and the page ends as one that missed them. */
  private holdBeforeAttach(body: PublishBody): void {
    const newest = this.beforeAttach.at(-1)
    if (body.lossy && newest?.lossy && newest.stream === body.stream) {
      this.beforeAttach.pop()
      this._memory.letGo(newest)
    }
    this.beforeAttach.push(body)
    this._memory.hold(body)
    const most = channelMemory.maxChannelMemory()
    if (this._memory.heldBytes > most) this.dropStaleBeforeAttach()
    if (this._memory.heldBytes <= most) return
    this.dropBeforeAttach()
    this.overflow(overflowReason(body))
  }

  /** As its replay's `dropFromGap`, for what it holds for its first
   *  attach: all of it, where it holds more than `toBytes` and more than
   *  one waits (any at 0). True where any went. */
  private dropBeforeAttachFromGap(toBytes: number): boolean {
    let mayGo = this.beforeAttach.length - 1
    if (toBytes === 0) mayGo = this.beforeAttach.length
    if (mayGo <= 0 || this._memory.heldBytes <= toBytes) return false
    this.dropBeforeAttach()
    return true
  }

  private dropBeforeAttach(): void {
    for (const body of this.beforeAttach) this._memory.letGo(body)
    this.beforeAttach = []
  }

  /** @internal A broadcast whose page stopped wanting `kind` drops what it held of
   *    it for its first attach. Room's stub
   *  picks what it delivers itself, so its page gets all it held. */
  _dropHeldOf(kind: BroadcastKind): void {
    let kindTag: number = TAG.PUBLISH_BINARY
    if (kind === 'text') kindTag = TAG.PUBLISH
    for (const body of this.beforeAttach) {
      if (body.frame[0] === kindTag) this._memory.letGo(body)
    }
    this.beforeAttach = this.beforeAttach.filter((body) => body.frame[0] !== kindTag)
  }

  /** What it held for its first attach goes first. */
  protected override sendHeldForAttach(peer: IndexedPeer): void {
    const held = this.beforeAttach
    this.dropBeforeAttach()
    for (const body of held) peer.sendPublish(body)
  }

  private lossyStream(stream: string): LossyStream<PublishBody> {
    return getOrCreate(
      this.lossyStreams,
      stream,
      () =>
        new LossyStream({
          path: () => this.lossyPath(),
          hand: (body) => this.forward(body),
          hold: (body) => this._memory.hold(body),
          letGo: (body) => {
            this._memory.letGo(body)
            if (this.lossyStreams.get(stream)?.held === null) this.owner?._onLossyDrained?.(stream)
          },
          dropReplaceable: () => this.dropReplaceableOf(stream),
          // A publish counts against no credit.
          outOfCredit: () => false,
          bytes: (body) => body.frame.byteLength,
        }),
    )
  }

  /** Calls `act` on the mailbox of each stream, which goes once it holds nothing. */
  private eachLossy(act: (lossy: LossyStream<PublishBody>) => void): void {
    for (const [stream, lossy] of this.lossyStreams) {
      act(lossy)
      if (lossy.held === null) this.lossyStreams.delete(stream)
    }
  }

  /** A graceful close goes behind what waits for its page: all of it but the stale lossy
   *  publishes no wire has taken, of which each stream leaves only its newest and the
   *  ones a plain publish of it followed. One that was cut ends with why instead. */
  override close(opts?: ChannelCloseOptions): Promise<ChannelCloseResult> {
    this.endOverflowed()
    if (this._phase === 'open') {
      this.peer?.dropStaleLossy()
      this.eachLossy((lossy) => lossy.flush())
    }
    return super.close(opts)
  }

  /** One that was cut ends with why, which its page reads, as its `onClose` does. */
  override abort(abortValue?: unknown, message?: string): void {
    this.endOverflowed()
    super.abort(abortValue, message)
  }

  /** @internal What waits to replace a newer lossy publish goes to the
   *    wire: nothing newer comes. */
  override _stopSending(): void {
    super._stopSending()
    this.eachLossy((lossy) => lossy.flush())
  }

  protected override onPageHas(lastSeq: number): void {
    super.onPageHas(lastSeq)
    this.eachLossy((lossy) => lossy.mayGo())
  }

  /** Its ABORT goes behind plain publishes and the lossy publishes they protect. Unhanded
   *  lossy publishes that can be skipped go. */
  protected override onAbortOwed(): void {
    this.abortOwed = { on: this.peer }
    this.eachLossy((lossy) => lossy.dispose())
    this.dropLossyBeforeAttach()
    if (this.peer) this.peer.dropUnhandedLossy()
    else this._replayBuffer?.dropLossy(Number.POSITIVE_INFINITY)
  }

  /** What it holds for its first attach loses the lossy publishes, of every stream or
   *  only of `only`, that no plain one of their stream, or of every stream, followed. */
  private dropLossyBeforeAttach(only?: string): void {
    this.dropBeforeAttachWhere((stream) => only === undefined || stream === only)
  }

  /** As `dropLossyBeforeAttach`, of those only the ones a newer one of their stream made stale. */
  private dropStaleBeforeAttach(): void {
    const newestKept = new Set<string>()
    this.dropBeforeAttachWhere((stream) => {
      if (newestKept.has(stream)) return true
      newestKept.add(stream)
      return false
    })
  }

  /** What it holds for its first attach loses the lossy publishes `goes` picks, newest
   *  first, of those no plain one of their stream, or of every stream, followed. */
  private dropBeforeAttachWhere(goes: (stream: string) => boolean): void {
    if (this.beforeAttach.length === 0) return
    const followed = new Set<string>()
    const kept: PublishBody[] = []
    for (const body of this.beforeAttach.reverse()) {
      const { stream, lossy } = body
      const replaceable = lossy && stream !== null && !followed.has(stream) && !followed.has(EVERY_STREAM)
      if (replaceable && goes(stream)) {
        this._memory.letGo(body)
        continue
      }
      if (!lossy && stream !== null) followed.add(stream)
      kept.push(body)
    }
    this.beforeAttach = kept.reverse()
  }

  /** Its publishes that no wire has taken go, lossy or not, unless it ended: its
   *  replay is then what its page reads. */
  protected override dropUnhanded(): void {
    if (this._phase === 'ended') return
    this.dropBeforeAttach()
    if (this.peer) this.peer.dropUnhanded()
    else this._replayBuffer?.dropNewestPublishes(Number.POSITIVE_INFINITY)
  }

  /** The lossy publishes of `stream` no wire has taken that a newer one replaces go,
   *  unless it ended: its replay is then what its page reads. */
  private dropReplaceableOf(stream: string): void {
    if (this._phase === 'ended') return
    if (this.peer) this.peer.dropReplaceableOf(stream)
    else this._replayBuffer?.dropReplaceableOf(stream, Number.POSITIVE_INFINITY)
  }

  /** `MemoryHolder`: near the budget, a newer lossy publish of `stream` is about to reach
   *  this object's pages. An open end on that object whose page reads the stream lets go
   *  of what the publish replaces, its wire's too. A closing one gets no newer publish,
   *  so of that stream it keeps only its newest, and what its page is owed. */
  replaceSuperseded(stream: string): void {
    if (this._phase === 'ended' || !this.onOwnObject()) return
    if (this.owner?._pageReads?.(stream) === false) return
    if (this._phase === 'open') {
      this.lossyStreams.get(stream)?.dispose()
      return this.dropSupersededOf(stream)
    }
    if (this.peer) this.peer.dropStaleLossy(stream)
    else this._replayBuffer?.dropStaleLossy(Number.POSITIVE_INFINITY, stream)
  }

  /** `MemoryHolder`: ended, it lets go as a plain channel does. Otherwise it lets go of
   *  the lossy publishes a newer one of their stream made stale, those its wire took
   *  included: its page reads them there, or skips them on a reconnect. */
  override letGoKept(): void {
    if (this._phase === 'ended') return super.letGoKept()
    if (!this.onOwnObject()) return
    // The newest publish waiting in its stream's mailbox is newer than all
    // else it holds of that stream.
    for (const [stream, lossy] of this.lossyStreams) {
      if (lossy.held === null) continue
      lossy.dropStale()
      this.dropSupersededOf(stream)
    }
    this.dropStaleBeforeAttach()
    if (this.peer) this.peer.dropStale()
    else this._replayBuffer?.dropStaleLossy(Number.POSITIVE_INFINITY)
  }

  /** The lossy publishes of `stream` a newer one replaces go, those its wire took included. */
  private dropSupersededOf(stream: string): void {
    this.dropLossyBeforeAttach(stream)
    if (this.peer) this.peer.dropSupersededOf(stream)
    else this._replayBuffer?.dropReplaceableOf(stream, Number.POSITIVE_INFINITY)
  }

  /** How many of its newest publishes no wire has: all of them while it has no wire.
   *  Ended, those of the wire its page reads its abort on. */
  private unhanded(): number {
    return (this.peer ?? this.abortOwed?.on)?.unhanded() ?? Number.POSITIVE_INFINITY
  }

  /** Its newest publish, where no wire has that yet. */
  get newestUnhanded(): PublishBody | undefined {
    if (this._phase === 'ended' || !this._replayBuffer) return undefined
    if (this.newestLossyStream !== null) {
      const newestLossy = this.lossyStreams.get(this.newestLossyStream)?.held
      if (newestLossy) return newestLossy
    }
    const newestBeforeAttach = this.beforeAttach.at(-1)
    if (newestBeforeAttach !== undefined) return newestBeforeAttach
    if (this.unhanded() === 0) return undefined
    return this._replayBuffer.newestPublish()
  }

  /** `MemoryHolder`: its page gets every publish it is owed, so where it would miss one
   *  no wire has, the channel ends: from that gap on everything goes, receipts too, and
   *  its page reads on up to the gap and no further. A lossy stream holds no publish
   *  waiting but its newest and those a plain one of it followed, so a page only on lossy
   *  publishes ends at 0, where not even that fits. The bytes go at once and the channel
   *  ends after the call that cut it (`overflow`). Ended by its abort, it is cut the same
   *  way, and the overflow takes the abort's place; the abort alone needs no memory, so
   *  without a gap it ends as it was going to. */
  shed(toBytes: number): void {
    const replay = this._replayBuffer
    const ended = this._phase === 'ended'
    if (!replay || (ended && this.abortOwed === null)) return
    if (toBytes === 0) this.eachLossy((lossy) => lossy.dispose())
    const gap = this.dropBeforeAttachFromGap(toBytes) || replay.dropFromGap(toBytes, this.unhanded()) > 0
    const peer = this.peer ?? this.abortOwed?.on
    if (gap) {
      peer?.sender.dropWaitingFrom(peer.index, 'publish')
      this.dropPendingFrames()
    }
    if (toBytes === 0 && !ended) this.overflow(NOT_EVEN_NEWEST)
    else if (gap) this.overflow(FELL_BEHIND)
  }

  /** What it held for its first attach goes with the frames it held for that. */
  protected override dropPendingFrames(): void {
    this.dropBeforeAttach()
    super.dropPendingFrames()
  }

  /** An answer past the gap would cross it: the channel ends first, and the
   *  publish it answers settles with that. */
  protected override sendAckRes(ackedSeq: number, result: string, status?: AckResultStatus): void {
    if (this.overflowed !== null) return this.endOverflowed()
    super.sendAckRes(ackedSeq, result, status)
  }

  /** It ends after the call that cut it, so no close callback runs inside that
   *  call. Only the object its page is on can write to its page, so cut from
   *  another it ends at the next delivery to it, its heartbeat, its attach,
   *  its answer or its close running out. */
  private overflow(why: string): void {
    this.overflowed ??= why
    if (this.onOwnObject()) queueMicrotask(() => this.endOverflowed())
  }

  private endOverflowed(): void {
    if (this.overflowed === null) return
    if (this._phase !== 'ended') {
      this.endWithError(WIRE_ERROR_CODE.OVERFLOW, new ChannelOverflowError(`Broadcast closed: ${this.overflowed}`))
      return
    }
    const owed = this.abortOwed
    if (owed === null) return
    this.abortOwed = null
    this.replaceEnd(WIRE_ERROR_CODE.OVERFLOW, owed.on)
  }

  override _attachPeer(peer: IndexedPeer, state: AttachState, endMissing = false): void {
    if (this.abortOwed !== null && this._phase === 'ended') this.abortOwed.on = peer
    this.lastPeer = peer
    super._attachPeer(peer, state, endMissing)
    this.endOverflowed()
    if (this.peer !== peer || this.isClosed) return
    // What waited for the wire this one replaced goes on this one, or waits for its room.
    this.eachLossy((lossy) => lossy.mayGo())
    assert(this.owner)
    this.owner._onPageAttach?.()
  }

  /** @internal Its publishes go on the wire an upgrade moved its page to, and what
   *    waited for the old wire goes there. */
  override _movePeer(peer: IndexedPeer): void {
    super._movePeer(peer)
    if (this.peer !== peer) return
    this.lastPeer = peer
    this.eachLossy((lossy) => lossy.mayGo())
  }

  override _acknowledge(): void {
    super._acknowledge()
    this.endOverflowed()
  }

  /** Its close running out is an event that ends one that was cut with
   *  why, in the timeout's place. */
  override _sendEnding(frame: EndingFrame): void {
    if (frame.kind === 'timedOut' && this.overflowed !== null) return this.endOverflowed()
    super._sendEnding(frame)
  }

  /** What it held for its first attach goes with the rest it buffered: an
   *  error ends it without them. */
  protected override endWithError(reason: WireErrorCode, err: Error): void {
    if (this._phase !== 'ended') this.dropBeforeAttach()
    super.endWithError(reason, err)
  }

  /** @internal Its page needs nothing more of it: no overflow can take the abort's
   *    place, and it lets go of the wire. */
  override _release(): void {
    this.abortOwed = null
    super._release()
  }

  /** A wire that closed has none of its publishes: once ended, its page away is cut as an
   *  open one's (`unhanded`). Open, what waits for the wire joins the replay first, which
   *  the next wire sends, as a plain channel's lossy sends do. */
  override _onPeerDisconnect(peer: IndexedPeer, reconnectTimeout: number): void {
    if (this.abortOwed?.on?.sender === peer.sender) this.abortOwed.on = null
    if (this._phase !== 'ended' && this.peer?.sender === peer.sender) {
      this.eachLossy((lossy) => lossy.flush())
    }
    super._onPeerDisconnect(peer, reconnectTimeout)
  }

  override _finalize(err: Error | undefined): void {
    if (this.endsPageGone) this.dropBeforeAttach()
    this.eachLossy((lossy) => lossy.dispose())
    this.lastPeer = null
    super._finalize(err)
    this.releaseCallWaits()
  }

  /** @internal Its close callbacks have been called. */
  get _closeFired(): boolean {
    return this.lifecycle.closeFired
  }

  override _onPeerPublishAckReqMessage(text: string, seq: number): Promise<void> {
    const owner = this.owner
    assert(owner)
    // What the publish carries is its owner's to hold, so its request
    // holds only the room for its answer.
    return this.answerHeld(seq, 0, () =>
      this.answerRequest(seq, [{ listener: (t: string) => owner._onPagePublish(t) }], text),
    )
  }

  override _onPeerPublishBinaryAckReqMessage(data: Uint8Array, seq: number): Promise<void> {
    const owner = this.owner
    assert(owner)
    return this.answerHeld(seq, 0, () =>
      this.answerRequest(seq, [{ listener: (d: Uint8Array) => owner._onPagePublishBinary(d) }], data),
    )
  }

  /** What it answers is its add-on's, whose page reads it whole: the
   *  serializer holds it, bytes included. */
  protected override serializeAnswer(answer: unknown): string {
    return stringify(answer)
  }

  /** A full buffer or a shield failure answers with the status its page's
   *  `publish()` rejects with. */
  protected override answerFailed(seq: number, err: unknown): void {
    if (err instanceof ChannelOverflowError) {
      return this.sendAckRes(seq, err.message, ACK_STATUS.OVERFLOW)
    }
    if (isShieldValidationError(err)) {
      return this.sendAckRes(seq, err.message, ACK_STATUS.SHIELD_ERROR)
    }
    super.answerFailed(seq, err)
  }

  /** Applies a want newer than the one it has: the wire and a call can each
   *  bring the page's. A closed one takes none: it would subscribe with nothing
   *  left to stop it. Its owner applies it as code of the call that returned it,
   *  which ran on the object its page is on. */
  protected override onPeerWant(want: Want): void {
    if (this.isClosed || want.version <= this.pageWant.version) return
    const owner = this.owner
    assert(owner)
    this.pageWant = want
    const pending = inRequestScope(this.carriedBy, () => [
      owner._onPageSubscription?.('text', want.text),
      owner._onPageSubscription?.('binary', want.binary),
      owner._onPageWantParts?.(want.parts),
    ])
    // A page that reads none of its publishes any more would only drop
    // those still waiting for its wire.
    if (!want.text && !want.binary && owner._pageReads?.() === false) this.dropUnhanded()
    const waits = pending.filter((p) => isPromise(p))
    this.pageWantInEffect = waits.length === 0
    if (!this.pageWantInEffect) void this.whenInEffect(want.version, waits)
  }

  /** Once what its owner returned for want `version` settled, that want is in effect,
   *  where it is still the page's; where it rejected, the broadcast ends. */
  private async whenInEffect(version: number, pending: Promise<void>[]): Promise<void> {
    try {
      await Promise.all(pending)
    } catch (err) {
      if (version !== this.pageWant.version) return
      if (err instanceof Error) this.endNotInEffect(err)
      else this.endNotInEffect(new Error(String(err)))
      return
    }
    if (version !== this.pageWant.version) return
    this.pageWantInEffect = true
    this._confirmWant()
  }

  /** Tells the page its want is in effect, and the calls waiting for it,
   *  where it is; else that waits (`whenInEffect`). A page that never
   *  asked for one has nothing to confirm. */
  override _confirmWant(): void {
    if (this.pageWant.version === 0 || !this.pageWantInEffect) return
    this.peer?.sendWanted(this.pageWant.version)
    this.releaseCallWaits()
  }

  /** The call waits until the want it carries is in effect, or the broadcast ended. Where
   *  the call's request goes first (its page left, or aborted the call), or the call
   *  waited `waitAtMost` (`connectTtl`), the broadcast ends now with an error its page
   *  reads: its telefunction runs without the subscription. */
  override _applyCallWant(want: Want, callAborted: AbortSignal, waitAtMost: number): Promise<void> | undefined {
    this.onPeerWant(want)
    this._confirmWant()
    // A want a closing broadcast didn't take never takes effect: the call
    // runs once the broadcast ended.
    if (want.version > this.pageWant.version) return this.closed.then(() => {})
    if (this.pageWantInEffect) return undefined
    return this.inEffectOrEnded(callAborted, waitAtMost)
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

  private releaseCallWaits(): void {
    for (const goOn of this.callWaits) goOn()
    this.callWaits.clear()
  }
}

/** Why a page's subscription ends where it can't hold `body`. */
function overflowReason(body: PublishBody): string {
  if (body.lossy) return NOT_EVEN_NEWEST
  return FELL_BEHIND
}
