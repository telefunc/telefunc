export { ClientBroadcast }

import type {
  BroadcastBinaryListener,
  BroadcastListener,
  ChannelData,
  ChannelPublishAck,
  ChannelPublishInfo,
} from '../channel.js'
import { Outcome, makePublishInfo, neverOpened, unsubscribeOf, type Unsubscribe } from '../channel.js'
import { stringifyValue } from '../../wire/stringifyValue.js'
import { parse } from '@brillout/json-serializer/parse'
import { encode, type ChannelCtrlFrame, type ChannelDataFrame, type SequencedEncoder } from '../../wire/frame.js'
import { TAG } from '../../wire/tags.js'
import { PUBLISH_BINARY_HEADER, type WirePublishInfo } from '../../wire/publishInfo.js'
import { HEADER } from '../../wire/header.js'
import { Listeners, type Registration } from '../../../utils/Listeners.js'
import { broadcastMessages } from '../channelMessages.js'
import { ChannelClosedError } from '../channelErrors.js'
import { isPromise } from '../../../utils/isPromise.js'
import { forListener } from '../listenerAnswer.js'
import { utf8ByteLength } from '../../../utils/utf8ByteLength.js'
import { createDeferred, type Deferred } from '../../../utils/createDeferred.js'
import { ClientChannel, type ClientChannelOptions } from './ClientChannel.js'
import { assert } from '../../../utils/assert.js'

type ClientBroadcastOptions = ClientChannelOptions & { key: string; lossy?: boolean }

class ClientBroadcast<T = unknown> extends ClientChannel {
  declare readonly key: string
  private readonly broadcastListeners = new Listeners<BroadcastListener<T>>()
  private readonly broadcastBinaryListeners = new Listeners<BroadcastBinaryListener>()
  /** A newer publish replaces this page's own that no wire has taken yet: see `sendPublish`. */
  private readonly lossy: boolean
  /** The receipt of this page's newest lossy publish, which one that takes its place gets too. */
  private newestReceipt: Promise<ChannelPublishAck> | null = null
  /** This page's lossy publishes a newer one took the place of before they went: the next that goes answers them. */
  private readonly skipped: Deferred<ChannelPublishAck>[] = []

  constructor(options: ClientBroadcastOptions) {
    super(options)
    this.lossy = options.lossy === true
    // Nothing waits on a publish's credit, so the page grants the largest window from the start.
    this.receiveCredit.widenByteWindow()
  }

  publish(data: ChannelData<T>): Promise<ChannelPublishAck> {
    if (this.stopped) throw this.lifecycle.sendRefusal()
    const text = stringifyValue(data, 'publish')
    const ret = this.sendPublish(encode.publishAckReq, text, (same) => same)
    ret.catch(() => {})
    return ret
  }

  override messages(options?: { signal?: AbortSignal }) {
    return broadcastMessages<ChannelData<T>>(this, options)
  }

  subscribe(callback: BroadcastListener<T>, options: { signal?: AbortSignal } = {}): Unsubscribe {
    return this.addSubscriber(this.broadcastListeners, 'text', callback, options)
  }

  publishBinary(data: Uint8Array): Promise<ChannelPublishAck> {
    if (this.stopped) throw this.lifecycle.sendRefusal()
    const ret = this.sendPublish(encode.publishBinaryAckReq, data, (bytes) => new Uint8Array(bytes))
    ret.catch(() => {})
    return ret
  }

  /** On a lossy broadcast, a publish waits for its path as a lossy send does, and one that takes the place of others
   *  gets their receipt; `keep` copies its data where it waits. */
  private sendPublish<D extends string | Uint8Array>(
    encodeFrame: SequencedEncoder<D>,
    data: D,
    keep: (data: D) => D,
  ): Promise<ChannelPublishAck> {
    if (!this.lossy) return this.sendAckReq<ChannelPublishAck, D>(encodeFrame, data).receipt
    const receipt = createDeferred<ChannelPublishAck>()
    let kept = data
    this.sendLossy({
      bytes: HEADER + (typeof data === 'string' ? utf8ByteLength(data) : data.byteLength),
      go: () => {
        const answer = this.publishNewest(encodeFrame, kept)
        for (const each of this.skipped.splice(0)) each.resolve(answer)
        receipt.resolve(answer)
      },
      keep: () => (kept = keep(kept)),
      skipped: () => this.skipped.push(receipt),
    })
    return receipt.promise
  }

  /** Puts a publish in the place of this page's newest lossy one while that waits on the wire, so that one's receipt
   *  answers it, or sends it. */
  private publishNewest<D>(encodeFrame: SequencedEncoder<D>, data: D): Promise<ChannelPublishAck> {
    const newest = this.newestReceipt
    if (newest !== null && this.replaceNewestLossy(encodeFrame, data) !== null) return newest
    const { seq, receipt } = this.sendAckReq<ChannelPublishAck, D>(encodeFrame, data)
    this.newestLossySeq = seq
    this.newestReceipt = receipt
    return receipt
  }

  subscribeBinary(callback: BroadcastBinaryListener, options: { signal?: AbortSignal } = {}): Unsubscribe {
    return this.addSubscriber(this.broadcastBinaryListeners, 'binary', callback, options)
  }

  /** Its `opened` settles once the server confirmed the want this subscriber needs, or the subscriber is removed: with
   *  the end as known then where the close callbacks were called. */
  private addSubscriber<L>(
    listeners: Listeners<L>,
    kind: 'text' | 'binary',
    callback: L,
    options: { signal?: AbortSignal },
  ): Unsubscribe {
    // Read once: a getter returning another signal the second time can't leave the listener unregistered.
    const { signal } = options
    if (signal?.aborted) return unsubscribeOf(() => {})
    // A closing one sends no want any more.
    if (this.stopped) return neverOpened(this.endError())
    const opened = new Outcome()
    const remove = listeners.add(callback, {
      signal,
      onRemove: () => {
        // Removed, it can no longer take effect: once its close callbacks were called, that is the end as known now.
        this._attach.stopWaiting(opened, this.lifecycle.closeFired ? this.endError() : true)
        if (listeners.size === 0) this.setSubscribed(kind, false)
      },
    })
    if (listeners.size === 1) this.setSubscribed(kind, true)
    const { wants } = this._attach
    assert(wants !== null)
    this._attach.waitFor(opened, wants.version)
    return unsubscribeOf(remove, opened)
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
    for (const { reject } of this.skipped.splice(0)) reject(end)
    this._attach.failWants(end)
    this.broadcastListeners.clear()
    this.broadcastBinaryListeners.clear()
  }

  private setSubscribed(kind: 'text' | 'binary', on: boolean): void {
    if (this.stopped) return
    assert(on !== (this._attach.wants?.[kind] ?? false))
    this.connection.sendWant(this, this._attach.changeWant(kind, on))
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
  private onPeerPublish(data: string, wireInfo: WirePublishInfo, bytes: number): void {
    this.receiveCredit.onPublishArrived()
    const parsed = parse(data) as ChannelData<T>
    this.deliverPublish(this.broadcastListeners.list(), () => parsed, wireInfo, bytes)
  }

  private onPeerPublishBinary(data: Uint8Array, wireInfo: WirePublishInfo, bytes: number): void {
    this.receiveCredit.onPublishArrived()
    const list = this.broadcastBinaryListeners.list()
    this.deliverPublish(list, (i) => forListener(data, list, i, HEADER + PUBLISH_BINARY_HEADER), wireInfo, bytes)
  }

  /** Calls each listener with its value, `valueFor` its index; an `Abort` stops the rest and leaves the publish
   *  unconsumed. A listener's promise isn't awaited. */
  private deliverPublish<V>(
    listeners: readonly Registration<(value: V, info: ChannelPublishInfo) => unknown>[],
    valueFor: (i: number) => V,
    wireInfo: WirePublishInfo,
    bytes: number,
  ): void {
    const info = makePublishInfo(this.key, wireInfo.seq, wireInfo.timestamp)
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
