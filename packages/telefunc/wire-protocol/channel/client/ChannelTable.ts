export { ChannelTable }
export type { ChannelRecord, ClosedState }

import type { ReplayBuffer } from './ReplayBuffer.js'
import type { MuxChannel } from './ClientConnection.js'
import { assert } from '../../../utils/assert.js'
import { seqNear, seqThrough } from '../../wire/seq.js'
import type { SequencedFrame } from '../../wire/frame.js'

type Attachment = 'pending' | 'awaited'

type ChannelState = { tag: 'pending'; attachment: Attachment } | { tag: 'open' } | ClosedState

type ClosedPhase =
  | { tag: 'initial'; attachment: Attachment; delivery: 'pending' | 'ended' }
  | { tag: 'attached'; delivery: 'pending' | 'delivered'; ping: 'unsent' | 'sent' }

/** A closed channel stays registered until the server confirms its frames or forgets the channel. */
class ClosedState {
  readonly tag = 'closed'
  private phase: ClosedPhase

  constructor(previous: Exclude<ChannelState, ClosedState>) {
    this.phase =
      previous.tag === 'pending'
        ? { tag: 'initial', attachment: previous.attachment, delivery: 'pending' }
        : { tag: 'attached', delivery: 'pending', ping: 'unsent' }
  }

  get initial(): boolean {
    return this.phase.tag === 'initial'
  }

  get delivered(): boolean {
    return this.phase.delivery !== 'pending'
  }

  get reported(): boolean {
    return this.phase.tag === 'attached' && this.phase.ping === 'sent'
  }

  get awaited(): boolean {
    return this.phase.tag === 'initial' && this.phase.attachment === 'awaited'
  }

  set awaited(awaited: boolean) {
    if (this.phase.tag === 'initial') this.phase.attachment = awaited ? 'awaited' : 'pending'
    else assert(!awaited)
  }

  confirmDelivery(complete: boolean): void {
    const { phase } = this
    if (phase.tag === 'initial') {
      this.phase = {
        tag: 'attached',
        delivery: complete || phase.delivery === 'ended' ? 'delivered' : 'pending',
        ping: 'unsent',
      }
    } else if (complete) {
      phase.delivery = 'delivered'
    }
  }

  endDelivery(): void {
    if (this.phase.tag === 'initial') this.phase.delivery = 'ended'
    else this.phase.delivery = 'delivered'
  }

  report(): void {
    assert(this.phase.tag === 'attached')
    this.phase.ping = 'sent'
  }
}

/** A channel the connection carries, indexed by its wire index and, while active, by its channel. */
class ChannelRecord {
  state: ChannelState = { tag: 'pending', attachment: 'pending' }
  /** The newest sequence number received from the server. */
  lastSeq = 0
  /** The wire and highest sequence number of the most recent refused request. */
  refused: { wire: number; throughSeq: number } | null = null

  constructor(
    readonly ix: number,
    readonly channel: MuxChannel,
    readonly replay: ReplayBuffer,
  ) {}

  /** The server omitted this initial channel from RECONCILED and still owes an ATTACH_RESULT. */
  get awaited(): boolean {
    const { state } = this
    return state.tag === 'closed' ? state.awaited : state.tag === 'pending' && state.attachment === 'awaited'
  }

  set awaited(awaited: boolean) {
    const { state } = this
    if (state.tag === 'closed') state.awaited = awaited
    else if (state.tag === 'pending') state.attachment = awaited ? 'awaited' : 'pending'
    else assert(!awaited)
  }
}

/** The channels a page's connection carries, one record per wire index. */
class ChannelTable {
  private readonly records = new Map<number, ChannelRecord>()
  /** The channels not closed: `close` takes one out while `records` still lists it. */
  private readonly byChannel = new Map<MuxChannel, ChannelRecord>()
  /** Channels no RECONCILE on the wire declared yet: the next one there declares them. */
  private readonly undeclared = new Set<ChannelRecord>()
  /** Closed channels not let go: a RECONCILE names them, as the server's answer tells when it has all they sent. */
  private readonly closed = new Set<ChannelRecord>()
  /** Channels let go since the last RECONCILE: the next one on the same wire releases them on the server. */
  private released: number[] = []

  get size(): number {
    return this.records.size
  }

  /** Every channel registered is closed. */
  get idle(): boolean {
    return this.byChannel.size === 0
  }

  /** Every closed channel kept has at the server all the page sent on it, or the server ended it. */
  get delivered(): boolean {
    for (const { state } of this.closed) if (state.tag === 'closed' && !state.delivered) return false
    return true
  }

  get hasUndeclared(): boolean {
    return this.undeclared.size > 0
  }

  get(ix: number): ChannelRecord | undefined {
    return this.records.get(ix)
  }

  /** `channel`'s record, while it isn't closed. */
  of(channel: MuxChannel): ChannelRecord | undefined {
    return this.byChannel.get(channel)
  }

  values(): IterableIterator<ChannelRecord> {
    return this.records.values()
  }

  /** The channels a RECONCILE on the wire that has the session names: the closed, then the undeclared, so the server
   *  lets go of what the closed kept before a new one's `onOpen()` may need it. */
  changed(): Set<ChannelRecord> {
    return new Set([...this.closed, ...this.undeclared])
  }

  isUndeclared(ix: number): boolean {
    const record = this.records.get(ix)
    return record !== undefined && this.undeclared.has(record)
  }

  /** A RECONCILE declared `record` to the server. */
  markDeclared(record: ChannelRecord): void {
    this.undeclared.delete(record)
  }

  /** The channels let go since the last call. */
  takeReleased(): number[] {
    const released = this.released
    this.released = []
    return released
  }

  /** The wire carries a seq's low 32 bits: the server's acknowledgement is the latest seq with them the page sent. */
  sentThrough(ix: number, lastSeq: number): number {
    return seqThrough(lastSeq, this.records.get(ix)?.replay.seq ?? 0)
  }

  /** The full seq of a frame the server sent on a channel, or null for a frame to drop. */
  receivedSeq(frame: SequencedFrame): number | null {
    const record = this.records.get(frame.index)
    // A channel this page let go.
    if (record === undefined) return null
    const prev = record.lastSeq
    // The header holds a seq's low 32 bits: the full seq is the one nearest the next, as no wire holds 2^31 frames.
    const seq = seqNear(frame.seq, prev + 1)
    // A seq already seen: a replay resends what arrived.
    if (seq <= prev) return null
    record.lastSeq = seq
    return seq
  }

  /** The server has what the page sent on channel `ix` through `lastSeq`, which its replay lets go. */
  serverHasThrough(ix: number, lastSeq: number): void {
    this.records.get(ix)?.replay.acknowledge(lastSeq)
  }

  /** Whether a RECONCILE lists it as `initial`: the server hasn't attached it yet. */
  isInitial({ state }: ChannelRecord): boolean {
    return state.tag === 'pending' || (state.tag === 'closed' && state.initial)
  }

  // ── Per-channel state transitions: every write of a `record.state`, or of its fields, goes through these. ──

  add(ix: number, channel: MuxChannel, replay: ReplayBuffer): ChannelRecord {
    const record = new ChannelRecord(ix, channel, replay)
    this.records.set(ix, record)
    this.byChannel.set(channel, record)
    this.undeclared.add(record)
    return record
  }

  open(record: ChannelRecord): void {
    assert(record.state.tag === 'pending')
    record.state = { tag: 'open' }
  }

  close(record: ChannelRecord): void {
    assert(record.state.tag !== 'closed')
    this.byChannel.delete(record.channel)
    record.state = new ClosedState(record.state)
    this.closed.add(record)
  }

  /** A closed channel the server attached has what the page sent on it through `lastSeq`. */
  serverHas({ replay }: ChannelRecord, state: ClosedState, lastSeq: number): void {
    replay.acknowledge(lastSeq)
    state.confirmDelivery(lastSeq >= replay.seq)
  }

  /** The server ended the closed channel: none of what the page sent on it goes again. */
  serverEnded({ replay }: ChannelRecord, state: ClosedState): void {
    state.endDelivery()
    replay.dispose()
  }

  /** A PING named the closed channel. */
  reported(state: ClosedState): void {
    state.report()
  }

  /** Drops all the channel holds, its ATTACH_RESULT wait too. */
  release(record: ChannelRecord): void {
    if (!this.undeclared.delete(record)) this.released.push(record.ix)
    this.closed.delete(record)
    this.records.delete(record.ix)
    this.byChannel.delete(record.channel)
    record.replay.dispose()
  }

  /** No channel waits for its ATTACH_RESULT. */
  stopAwaiting(): void {
    for (const record of this.records.values()) record.awaited = false
  }

  clear(): void {
    for (const { replay } of this.records.values()) replay.dispose()
    this.records.clear()
    this.byChannel.clear()
    this.undeclared.clear()
    this.closed.clear()
    this.released = []
  }
}
