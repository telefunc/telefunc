export { ReplayBuffer }
export type { ReplayEntry, Stall }

import type { OutboundFrameKind } from './ClientConnection.js'
import { readTag } from '../../wire/header.js'
import { replayKindOf, type ReplayKind } from '../../wire/tags.js'
import { assert } from '../../../utils/assert.js'
import { SeqQueue } from '../SeqQueue.js'

/** Sent sequenced frames, each with the kind it was sent with, till their peer acks them, in queues by tag; a data
 *  queue evicts its oldest past its budget. */
class ReplayBuffer {
  /** Each kind's queue, made at its first frame. */
  private readonly queues: Partial<Record<ReplayKind, ReplayQueue>> = {}
  private readonly budgets: Record<ReplayKind, number>
  private issuedSeq = 0
  /** The highest seq pushed. */
  private pushedSeq = 0
  /** The highest seq the peer acknowledged. */
  private acknowledgedSeq = 0
  private stallDate: Stall | null = null

  /** Since when what was handed out past what the peer acknowledged has waited for it: dated at a loss, and only the
   *  peer acknowledging more clears it. */
  get stall(): Stall | null {
    return this.stallDate
  }

  /** The highest seq the peer acknowledged. */
  get acknowledged(): number {
    return this.acknowledgedSeq
  }

  /** A try was lost at `at`: what the peer hasn't acknowledged is dated from then, unless it is already. */
  dateStall(at: number): void {
    if (this.stallDate === null && this.acknowledgedSeq < this.issuedSeq) this.stallDate = { since: at }
  }

  /** The last seq handed out (see `nextSeq`). */
  get seq(): number {
    return this.issuedSeq
  }

  constructor(maxBytes: number) {
    // The frame that ends a channel is small, and none is dropped for size.
    this.budgets = { text: maxBytes, binary: maxBytes, closing: Infinity }
  }

  /** Whether a seq handed out isn't pushed yet: its frame waits above the wire. */
  get hasUnhanded(): boolean {
    return this.issuedSeq > this.pushedSeq
  }

  /** Hands out the next seq. */
  nextSeq(): number {
    return ++this.issuedSeq
  }

  /** Stores a frame, its kind and when its connection handed it among all its channels' frames (`handed`), its seq no
   *  less than the last pushed, in its queue; none larger than the queue's budget. */
  push(seq: number, frame: Uint8Array<ArrayBuffer>, kind: OutboundFrameKind, handed: number): void {
    assert(seq <= this.issuedSeq)
    assert(seq >= this.pushedSeq)
    this.pushedSeq = seq
    const replayKind = replayKindOf(readTag(frame))
    const queue = (this.queues[replayKind] ??= new ReplayQueue(this.budgets[replayKind]))
    queue.push({ kind, frame, handed, seq })
  }

  /** The peer has every frame through `lastSeq`, which a reconnect never asks for again: they go. */
  acknowledge(lastSeq: number): void {
    // Nothing new: its queues dropped through it.
    if (lastSeq <= this.acknowledgedSeq) return
    this.acknowledgedSeq = lastSeq
    this.stallDate = null
    for (const kind of REPLAY_KINDS) this.queues[kind]?.acknowledge(lastSeq)
  }

  /** The frames with afterSeq < seq <= throughSeq, by seq, or null if it dropped one of them. */
  getAfter(afterSeq: number, throughSeq: number): ReplayEntry[] | null {
    // Each queue's run is in seq order already, so the sort only merges them.
    const run = REPLAY_KINDS.flatMap((kind) => this.queues[kind]?.getAfter(afterSeq, throughSeq) ?? [])
    run.sort((a, b) => a.seq - b.seq)
    // Every seq through the highest pushed was pushed, each to one queue, so one missing was dropped.
    return run.length >= Math.min(throughSeq, this.pushedSeq) - afterSeq ? run : null
  }

  get length(): number {
    let length = 0
    for (const kind of REPLAY_KINDS) length += this.queues[kind]?.length ?? 0
    return length
  }

  /** Lets go of every frame it holds; its seqs stay. */
  dispose(): void {
    for (const kind of REPLAY_KINDS) this.queues[kind]?.dispose()
    this.stallDate = null
  }
}

/** When a channel's unacknowledged data was dated: a frame the page read from the server after it shows a server that
 *  could have acknowledged it. */
type Stall = { since: number }

const REPLAY_KINDS: readonly ReplayKind[] = ['text', 'binary', 'closing']

/** A stored frame, with its seq, the kind it was sent with and when its connection handed it among all its channels'
 *  frames. */
type ReplayEntry = { kind: OutboundFrameKind; frame: Uint8Array<ArrayBuffer>; handed: number; seq: number }

/** One kind's frames, oldest first, within a byte budget; `ReplayBuffer` keeps one per replay kind, made at its first
 *  frame. */
class ReplayQueue {
  private readonly frames = new SeqQueue<ReplayEntry>()
  private totalBytes = 0
  private readonly maxBytes: number

  constructor(maxBytes: number) {
    this.maxBytes = maxBytes
  }

  get length(): number {
    return this.frames.length
  }

  /** Stores an encoded frame, none larger than the budget as no frame passes the server's limit, and evicts the oldest
   *  while over the budget. */
  push(entry: ReplayEntry): void {
    const bytes = entry.frame.byteLength
    assert(bytes <= this.maxBytes)
    this.frames.push(entry.seq, entry)
    this.totalBytes += bytes
    let evicted = 0
    while (this.totalBytes > this.maxBytes) this.totalBytes -= this.frames.at(evicted++).frame.byteLength
    this.frames.dropOldest(evicted)
  }

  acknowledge(lastSeq: number): void {
    const acknowledged = this.frames.indexAfter(lastSeq)
    for (let i = 0; i < acknowledged; i++) this.totalBytes -= this.frames.at(i).frame.byteLength
    this.frames.dropOldest(acknowledged)
  }

  /** The stored frames with afterSeq < seq <= throughSeq. */
  getAfter(afterSeq: number, throughSeq: number): ReplayEntry[] {
    const run: ReplayEntry[] = []
    for (let i = this.frames.indexAfter(afterSeq); i < this.frames.length && this.frames.seqAt(i) <= throughSeq; i++) {
      run.push(this.frames.at(i))
    }
    return run
  }

  dispose(): void {
    this.frames.clear()
    this.totalBytes = 0
  }
}
