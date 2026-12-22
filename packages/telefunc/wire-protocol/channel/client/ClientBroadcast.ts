export { ClientBroadcast }

import type {
  BroadcastBinaryListener,
  BroadcastListener,
  BroadcastListenerByKind,
  BroadcastListeners,
  BroadcastPublishOptions,
  ChannelData,
  ChannelPublishAck,
  ChannelPublishInfo,
} from '../channel.js'
import { Outcome, neverOpened, stringifyValue, unsubscribeOf, type Unsubscribe } from '../channel.js'
import { parse } from '@brillout/json-serializer/parse'
import { stringify } from '@brillout/json-serializer/stringify'
import { encode, type ChannelCtrlFrame, type ChannelDataFrame, type SequencedEncoder } from '../../wire/frame.js'
import { TAG } from '../../wire/tags.js'
import type { BroadcastKind } from '../../wire/payloads.js'
import { PUBLISH_BINARY_HEADER, type WirePublishInfo } from '../../wire/publishInfo.js'
import { HEADER } from '../../wire/header.js'
import { Listeners, type Registration } from '../../../utils/Listeners.js'
import { broadcastMessages } from '../channelMessages.js'
import { binaryData, binaryPayload, textPayload } from '../broadcastPayload.js'
import { ChannelClosedError, ChannelOverflowError } from '../channelErrors.js'
import { NetworkError } from '../../../shared/NetworkError.js'
import { classifyTelefuncError } from '../errorClassification.js'
import { isPromise } from '../../../utils/isPromise.js'
import { forListener } from '../listenerAnswer.js'
import { ClientChannel, reportChannelError, type ClientChannelOptions, type LossySend } from './ClientChannel.js'
import { EVERY_STREAM } from '../ownStream.js'
import type { GrantRow } from '../../wire/frame.js'
import type { LossyStream } from '../LossyStream.js'
import { createDeferred, type Deferred } from '../../../utils/createDeferred.js'
import { getOrCreate } from '../../../utils/getOrCreate.js'
import { utf8ByteLength } from '../../../utils/utf8ByteLength.js'
import { assert } from '../../../utils/assert.js'

/** A lossy stream's publishes: those that wait for the wire's path, and the newest that went. */
type LossyPublishes = {
  /** Its publishes that wait for the path, taking turns with the other streams'. */
  readonly mailbox: LossyStream<LossySend>
  /** Its newest publish that went: a newer one takes its place while it still waits on
   *  the wire as the channel's last frame, and gets its receipt. */
  newest: { seq: number; receipt: Promise<ChannelPublishAck> } | null
  /** Its publishes a newer one took the place of before they went: the
   *  next that goes answers them. */
  readonly skipped: Deferred<ChannelPublishAck>[]
}

/** A page's end of a Broadcast: it receives `T`, and publishes `Publish`, which is `T`
 *  unless the server takes another message than it sends. */
class ClientBroadcast<T = unknown, Publish = T> extends ClientChannel {
  readonly key: string
  private readonly subscribers: BroadcastListeners<T> = {
    text: new Listeners(),
    binary: new Listeners(),
  }
  /** Reads the parts that changed in this task, until it declares them. */
  private dueParts: (() => unknown) | null = null
  /** The lossy publishes of each stream that has one waiting, or the newest that went. */
  private readonly lossyStreams = new Map<string, LossyPublishes>()
  /** The stream of the newest lossy publish that went. */
  private newestLossyStream: string | null = null

  constructor({ key, ...options }: ClientChannelOptions & { key: string }) {
    super(options)
    this.key = key
    // Nothing waits on a publish's credit, so the page grants the largest window from the start.
    this.receiveCredit.widenByteWindow()
  }

  /** @internal Register a local listener without changing what it asks the
   *    server for; it gets each payload as it
   *  arrived. */
  _subscribeLocal<K extends BroadcastKind>(kind: K, callback: BroadcastListenerByKind<T>[K]): () => void {
    return this.subscribers[kind].add(callback)
  }

  /** @internal Sends what `reply` resolves to, also while closing: a graceful
   *    close waits for it, as for an ack's
   *  answer. A reply it can't send is reported, and `failure` goes instead. */
  _sendReply(reply: Promise<unknown>, failure: unknown): void {
    void this.lifecycle.trackAck(this.sendSettledReply(reply, failure))
  }

  private async sendSettledReply(reply: Promise<unknown>, failure: unknown): Promise<void> {
    const data = await reply
    try {
      this.sendReplyData(data)
    } catch (err) {
      this.lifecycle.handleCallbackError(err)
      this.sendReplyData(failure)
    }
  }

  /** @internal Changes what it wants the server to send it, as one versioned
   *    want: the wire, a reconnect's RECONCILE
   *  entry and each call made while the server hasn't confirmed it carry it. */
  _setSubscribed(kind: BroadcastKind, on: boolean): void {
    if (on === (this._attach.wants?.[kind] ?? false) || this.stopped) return
    this.connection.sendWant(this, this._attach.changeWant({ [kind]: on }))
  }

  /** @internal Changes what an add-on built on it wants beyond its two kinds
   *    (`Want`'s `parts`), as `_setSubscribed`
   *  does, once for all the changes of a task: `parts` reads them when it
   *  declares them. */
  _setWantParts(parts: () => unknown): void {
    if (this.stopped) return
    if (this.dueParts === null) this.connection.wantDue(this)
    this.dueParts = parts
  }

  /** @internal Declares the parts that changed in this task, if any. */
  _declareWant(): void {
    const parts = this.dueParts
    this.dueParts = null
    if (parts === null || this.stopped) return
    this.connection.sendWant(this, this._attach.changeWant({ parts: parts() }))
  }

  publish(data: ChannelData<Publish>, options?: BroadcastPublishOptions): Promise<ChannelPublishAck> {
    const { lossy = false } = options ?? {}
    const payload = textPayload(stringifyValue(data, 'publish'), lossy)
    let stream = EVERY_STREAM
    if (lossy) stream = 'text'
    return reportingUnexpected(this.sendPublish(TEXT_PUBLISH, payload, { stream, lossy }))
  }

  /** @internal An add-on's publish, which leaves reporting its rejection
   *    to the caller. Its answer is what the
   *  add-on's own end of the channel answers it with, which only the add-on reads. The
   *  serializer holds it whole, bytes included. */
  _publishUnreported(data: ChannelData<Publish>): Promise<unknown> {
    return this.sendPublish(TEXT_PUBLISH, stringify(data), { stream: null, lossy: false })
  }

  /** @internal An add-on's request, which its own end of the channel answers. The
   *    serializer holds the request and its
   *  answer whole, bytes included. */
  _sendRequest(data: unknown): Promise<unknown> {
    if (this.stopped) throw this.lifecycle.sendRefusal()
    return this.sendAckReq<unknown, string>(encode.textAckReq, stringify(data)).receipt
  }

  override messages(options?: { signal?: AbortSignal }) {
    return broadcastMessages<ChannelData<T>>(this, options)
  }

  subscribe(callback: BroadcastListener<T>, options: { signal?: AbortSignal } = {}): Unsubscribe {
    return this.subscribeWired('text', callback, options)
  }

  publishBinary(data: Uint8Array, options?: BroadcastPublishOptions): Promise<ChannelPublishAck> {
    const { lossy = false } = options ?? {}
    const payload = binaryPayload(data, lossy)
    let stream = EVERY_STREAM
    if (lossy) stream = 'binary'
    return reportingUnexpected(this.sendPublish(BINARY_PUBLISH, payload, { stream, lossy }))
  }

  /** @internal A publish of `data` as it is, which leaves reporting its rejection
   *    to the caller. Its answer is what the
   *  add-on's own end of the channel answers it with, which only the add-on reads. */
  _publishBinaryUnreported(data: Uint8Array, stream: string, lossy: boolean): Promise<unknown> {
    return this.sendPublish(BINARY_PUBLISH, data, { stream, lossy })
  }

  /** A lossy publish of `stream` waits for its path in the stream's mailbox, as a lossy
   *  send does: a newer one of the stream takes its place there, or on the wire while it
   *  is the channel's last frame, and gets its receipt. A plain publish of the stream, or
   *  of `EVERY_STREAM`, goes after the lossy ones of it that wait; one of no stream
   *  (`null`), an add-on's own, after none. */
  private sendPublish<D extends string | Uint8Array>(
    { encodeFrame, keep }: PublishForm<D>,
    data: D,
    { stream, lossy }: { stream: string | null; lossy: boolean },
  ): Promise<ChannelPublishAck> {
    if (this.stopped) throw this.lifecycle.sendRefusal()
    let bytes = HEADER
    if (typeof data === 'string') bytes += utf8ByteLength(data)
    else bytes += data.byteLength
    if (stream === null || !lossy) {
      if (stream !== null) this.lossyGoesFirst(stream, bytes)
      return this.sendAckReq<ChannelPublishAck, D>(encodeFrame, data).receipt
    }
    const publishes = getOrCreate(this.lossyStreams, stream, () => ({
      mailbox: this.lossyMailbox(),
      newest: null,
      skipped: [],
    }))
    const receipt = createDeferred<ChannelPublishAck>()
    let kept = data
    this.sendLossy(
      {
        bytes,
        go: () => {
          const answer = this.publishNewest(stream, publishes, encodeFrame, kept)
          for (const each of publishes.skipped.splice(0)) each.resolve(answer)
          receipt.resolve(answer)
        },
        keep: () => (kept = keep(kept)),
        skipped: () => publishes.skipped.push(receipt),
      },
      publishes.mailbox,
    )
    return receipt.promise
  }

  /** The lossy publishes of `stream`, or of every stream, that wait go before a plain
   *  publish of `bytes` of it, unless that one is too large, which throws first. */
  private lossyGoesFirst(stream: string, bytes: number): void {
    if (this.lossyStreams.size === 0) return
    let fits = false
    for (const [of, { mailbox }] of this.lossyStreams) {
      if (mailbox.held === null || (stream !== EVERY_STREAM && of !== stream)) continue
      if (!fits) this.connection.assertFits(this, bytes)
      fits = true
      mailbox.flush()
    }
  }

  /** Puts a publish in the place of the stream's newest lossy one while that waits on
   *  the wire as the channel's last frame, so that one's receipt answers it, or sends
   *  it. The stream that went before, with nothing waiting, has no publish left to
   *  take the place of, and is forgotten. */
  private publishNewest<D>(
    stream: string,
    publishes: LossyPublishes,
    encodeFrame: SequencedEncoder<D>,
    data: D,
  ): Promise<ChannelPublishAck> {
    const { newest } = publishes
    if (newest !== null && this.connection.replaceWaiting(this, newest.seq, encodeFrame, data) !== null) {
      return newest.receipt
    }
    const { seq, receipt } = this.sendAckReq<ChannelPublishAck, D>(encodeFrame, data)
    if (seq === undefined) publishes.newest = null
    else publishes.newest = { seq, receipt }
    // The ABORT takes its place while it waits as the channel's last frame.
    this.newestLossySeq = seq
    const before = this.newestLossyStream
    if (before !== null && before !== stream && this.lossyStreams.get(before)?.mailbox.held === null) {
      this.lossyStreams.delete(before)
    }
    this.newestLossyStream = stream
    return receipt
  }

  /** @internal */
  override _onGrant(row: GrantRow): void {
    super._onGrant(row)
    for (const { mailbox } of this.lossyStreams.values()) mailbox.mayGo()
  }

  /** @internal */
  override _stopSending(): void {
    super._stopSending()
    for (const { mailbox } of this.lossyStreams.values()) mailbox.flush()
  }

  protected override disposeLossy(): void {
    super.disposeLossy()
    for (const { mailbox } of this.lossyStreams.values()) mailbox.dispose()
  }

  subscribeBinary(callback: BroadcastBinaryListener, options: { signal?: AbortSignal } = {}): Unsubscribe {
    const listener: BroadcastBinaryListener = (payload, info) => callback(binaryData(payload), info)
    return this.subscribeWired('binary', listener, options)
  }

  protected override dispatchCtrl(frame: ChannelCtrlFrame): void {
    if (frame.tag === TAG.WANTED) this.onWanted(frame.version)
    else super.dispatchCtrl(frame)
  }

  private onWanted(version: number): void {
    this._attach.confirmWant(version)
    if (this._attach.unconfirmedWant === null) this.connection.wantSettled(this)
  }

  override _finalize(err: Error | undefined): void {
    super._finalize(err)
    // What waits gets the end: one its close callbacks removed too.
    const end = err ?? new ChannelClosedError()
    for (const { skipped } of this.lossyStreams.values()) {
      for (const { reject } of skipped.splice(0)) reject(end)
    }
    this.lossyStreams.clear()
    this._attach.failWants(end)
    this.subscribers.text.clear()
    this.subscribers.binary.clear()
  }

  /** The first listener of a kind subscribes the wire, and the last one's removal
   *  unsubscribes it. Its `opened` settles once the server confirmed the want this
   *  subscriber needs, or the subscriber is removed: with the end as known then
   *  where the close callbacks were called. */
  private subscribeWired<K extends BroadcastKind>(
    kind: K,
    callback: BroadcastListenerByKind<T>[K],
    options: { signal?: AbortSignal },
  ): Unsubscribe {
    // Read once: a getter returning another signal the second time can't leave the listener unregistered.
    const { signal } = options
    if (signal?.aborted) return unsubscribeOf(() => {})
    // A closing one sends no want any more.
    if (this.stopped) return neverOpened(this.endError())
    const opened = new Outcome()
    if (this.subscribers[kind].size === 0) this._setSubscribed(kind, true)
    const remove = this.subscribers[kind].add(callback, {
      signal,
      onRemove: () => {
        // Removed, it can no longer take effect: once its close callbacks were called, that is the end as known now.
        this._attach.stopWaiting(opened, this.lifecycle.closeFired ? this.endError() : true)
        if (this.subscribers[kind].size === 0) this._setSubscribed(kind, false)
      },
    })
    const { wants } = this._attach
    assert(wants !== null)
    this._attach.waitFor(opened, wants.version)
    return unsubscribeOf(remove, opened)
  }

  private sendReplyData(data: unknown): void {
    const sent = this.connection.sendSequenced(this, 'data', encode.text, stringify(data))
    this.sendCredit.count(sent?.byteLength ?? 0)
  }

  protected override dispatchDataFrame(frame: ChannelDataFrame): void {
    if (frame.tag === TAG.PUBLISH) {
      this.onPeerPublish(frame.text, frame.info, frame.bytes)
      return
    }
    if (frame.tag === TAG.PUBLISH_BINARY) {
      this.onPeerPublishBinary(frame.data as Uint8Array<ArrayBuffer>, frame.info, frame.bytes)
      return
    }
    super.dispatchDataFrame(frame)
  }

  /** A publish counts in bytes, consumed once the listeners ran, so the server sees how far behind the page is. */
  private onPeerPublish(payload: string, wireInfo: WirePublishInfo, bytes: number): void {
    this.receiveCredit.onPublishArrived()
    // The wire carries no type: `T` is what the key's publishers send, as its subscriber declares.
    const parsed = parse(payload) as ChannelData<T>
    this.deliverPublish(this.subscribers.text.list(), () => parsed, wireInfo, bytes)
  }

  /** A `subscribeBinary()` listener reads the payload's mark, as Room's
   *  local ones read their own frames. */
  private onPeerPublishBinary(payload: Uint8Array, wireInfo: WirePublishInfo, bytes: number): void {
    this.receiveCredit.onPublishArrived()
    const list = this.subscribers.binary.list()
    const valueFor = (i: number) => forListener(payload, list, i, HEADER + PUBLISH_BINARY_HEADER)
    this.deliverPublish(list, valueFor, wireInfo, bytes)
  }

  /** Calls each listener with its value, `valueFor` its index; an `Abort` stops the rest and leaves the publish
   *  unconsumed. A listener's promise isn't awaited. */
  private deliverPublish<V>(
    listeners: readonly Registration<(value: V, info: ChannelPublishInfo) => unknown>[],
    valueFor: (i: number) => V,
    wireInfo: WirePublishInfo,
    bytes: number,
  ): void {
    const info = { key: this.key, seq: wireInfo.seq, timestamp: wireInfo.timestamp }
    for (const [i, { listener }] of listeners.entries()) {
      if (!listener) continue
      try {
        const result = listener(valueFor(i), info)
        if (isPromise(result)) result.catch((err: unknown) => this.lifecycle.handleCallbackError(err))
      } catch (err) {
        if (this.lifecycle.handleCallbackError(err)) return
      }
    }
    this.receiveCredit.onPublishConsumed(bytes)
  }
}

/** Reports a publish rejection that is a bug; the caller still sees every rejection. */
function reportingUnexpected(publish: Promise<ChannelPublishAck>): Promise<ChannelPublishAck> {
  void reportIfBug(publish)
  return publish
}

async function reportIfBug(publish: Promise<ChannelPublishAck>): Promise<void> {
  try {
    await publish
  } catch (err) {
    if (classifyTelefuncError(err, isExpectedChannelFailure).kind === 'bug') reportChannelError(err)
  }
}

function isExpectedChannelFailure(err: unknown): err is ChannelClosedError | ChannelOverflowError | NetworkError {
  return err instanceof ChannelClosedError || err instanceof ChannelOverflowError || err instanceof NetworkError
}

/** How a publish's data is framed, and kept where it waits: bytes are copied, as their
 *  caller may write into its own from then on. */
type PublishForm<D> = { encodeFrame: SequencedEncoder<D>; keep: (data: D) => D }
const TEXT_PUBLISH: PublishForm<string> = {
  encodeFrame: encode.publishAckReq,
  keep: (same) => same,
}
const BINARY_PUBLISH: PublishForm<Uint8Array> = {
  encodeFrame: encode.publishBinaryAckReq,
  keep: (bytes) => new Uint8Array(bytes),
}
