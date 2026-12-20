export { ChannelTable }
export type { ChannelRecord, ClosedState }

import type { ReplayBuffer, ReplayEntry } from './ReplayBuffer.js'
import type { MuxChannel } from './ClientConnection.js'
import { assert } from '../../../utils/assert.js'
import { seqNear, seqThrough } from '../../wire/seq.js'
import type { SequencedFrame } from '../../wire/frame.js'
import { U32_SIZE } from '../../wire/envelope.js'

/** `closed`: unregistered, and kept till released, as the RECONCILE releasing it, or a new wire's leaving it out, ends
 *  it on the server. */
type ChannelState =
  | { tag: 'pending' }
  | { tag: 'open' }
  | {
      tag: 'closed'
      initial: boolean
      /** The server has all the page sent on it, or ended it. */
      delivered: boolean
      /** A PING named it. */
      reported: boolean
    }

type ClosedState = Extract<ChannelState, { tag: 'closed' }>

/** A channel the connection carries, at its wire index. */
type ChannelRecord = {
  readonly ix: number
  readonly channel: MuxChannel
  state: ChannelState
  /** What the page sent on it, till the server has it. */
  readonly replay: ReplayBuffer
  /** The newest seq the server sent on it. */
  lastSeq: number
  /** An initial channel a RECONCILED left out, till its ATTACH_RESULT: what it queues waits, so its replay goes first. */
  awaited: boolean
  /** The last time a request carrying what it sent was refused: on `wire`, through `throughSeq`. */
  refused: { wire: number; throughSeq: number } | null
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
    for (const { state } of this.closed) {
      assert(state.tag === 'closed')
      if (!state.delivered) return false
    }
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
    const changed = new Set(this.closed)
    for (const record of this.undeclared) changed.add(record)
    return changed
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

  /** What the page sent that the server hasn't acknowledged, in the order the page handed it; none where its frames,
   *  each with its length, pass `maxBytes`. A channel the server ended, or whose replay let some go, adds none. */
  unacknowledged(maxBytes: number): Uint8Array<ArrayBuffer>[] {
    const entries: ReplayEntry[] = []
    let bytes = 0
    for (const { replay } of this.records.values()) {
      const run = replay.getAfter(replay.acknowledged, replay.seq)
      if (run === null) continue
      for (const entry of run) {
        bytes += U32_SIZE + entry.frame.byteLength
        entries.push(entry)
      }
      if (bytes > maxBytes) return []
    }
    return entries.sort((a, b) => a.handed - b.handed).map(({ frame }) => frame)
  }

  /** Whether a RECONCILE lists it as `initial`: the server hasn't attached it yet. */
  isInitial({ state }: ChannelRecord): boolean {
    return state.tag === 'pending' || (state.tag === 'closed' && state.initial)
  }

  // ── Per-channel state transitions: every write of a `record.state`, or of its fields, goes through these. ──

  add(ix: number, channel: MuxChannel, replay: ReplayBuffer): ChannelRecord {
    const record: ChannelRecord = {
      ix,
      channel,
      state: { tag: 'pending' },
      replay,
      lastSeq: 0,
      awaited: false,
      refused: null,
    }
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
    record.state = { tag: 'closed', initial: record.state.tag === 'pending', delivered: false, reported: false }
    this.closed.add(record)
  }

  /** A closed channel the server attached has what the page sent on it through `lastSeq`. */
  serverHas({ replay }: ChannelRecord, state: ClosedState, lastSeq: number): void {
    state.initial = false
    replay.acknowledge(lastSeq)
    if (lastSeq >= replay.seq) state.delivered = true
  }

  /** The server ended the closed channel: none of what the page sent on it goes again. */
  serverEnded({ replay }: ChannelRecord, state: ClosedState): void {
    state.delivered = true
    replay.dispose()
  }

  /** A PING named the closed channel. */
  reported(state: ClosedState): void {
    state.reported = true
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
