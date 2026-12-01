export { AwaitedChannels, RecvBacklog, RegistrationWaits }
export type { AwaitedChannel }

import { encode, type ChannelFrame } from '../../wire/frame.js'
import type { ReconcileOpenEntry } from '../../wire/payloads.js'
import type { RefusalCause } from '../endCause.js'
import type { WireEntry } from './ChannelMux.js'
import { assert } from '../../../utils/assert.js'

/** Bytes and frames a wire has received and has yet to handle, in all and of each channel, by its index. */
class RecvBacklog {
  bytes = 0
  frames = 0
  readonly byIx = new Map<number, { bytes: number; frames: number }>()

  /** Counts `bytes` and `frames` more of channel `ix`, or of none; negative ones are handled. A channel is kept while
   *  it has frames unhandled, and none goes below none. */
  add(ix: number | undefined, bytes: number, frames: number): void {
    this.bytes += bytes
    this.frames += frames
    if (ix === undefined) return
    const channel = this.byIx.get(ix)
    if (channel === undefined) {
      assert(frames > 0)
      this.byIx.set(ix, { bytes, frames })
      return
    }
    channel.bytes += bytes
    channel.frames += frames
    assert(channel.frames >= 0)
    if (channel.frames === 0) this.byIx.delete(ix)
  }
}

type HeldFrame = { frame: ChannelFrame; bytes: number }

type RegistrationResult = { tag: 'pending'; frames: HeldFrame[] } | { tag: 'refused'; cause: RefusalCause }

type AwaitedStatus =
  | { tag: 'waiting'; timer: ReturnType<typeof setTimeout> | null; result: RegistrationResult }
  | { tag: 'attached'; frames: HeldFrame[] }
  | { tag: 'expired' }

/** A channel whose RECONCILE arrived before registration. ATTACH_RESULT reports its eventual outcome. */
type AwaitedChannel = {
  readonly channelId: string
  open: ReconcileOpenEntry
  entry: WireEntry
  status: AwaitedStatus
}

type AwaitedChannelsOptions = {
  /** Receive backlog for this wire. */
  backlog: RecvBacklog
  /** Registration waits shared by all wires in the mux. */
  waits: RegistrationWaits
}

/** Tracks a wire's awaited channels by index and counts their queued frames in its receive backlog. */
class AwaitedChannels {
  private readonly byIx = new Map<number, AwaitedChannel>()
  private readonly backlog: RecvBacklog
  private readonly waits: RegistrationWaits
  private attachedCount = 0

  constructor({ backlog, waits }: AwaitedChannelsOptions) {
    this.backlog = backlog
    this.waits = waits
  }

  get(ix: number): AwaitedChannel | undefined {
    return this.byIx.get(ix)
  }

  /** Counts channels that are outside the session, including expired entries. */
  get unattached(): number {
    return this.byIx.size - this.attachedCount
  }

  /** Adds a channel and accounts for any frames transferred from its previous wire. */
  add(awaited: AwaitedChannel, held: HeldFrame[] = NOTHING_HELD): void {
    for (const { frame, bytes } of held) this.hold(awaited, frame, bytes)
    this.byIx.set(awaited.open.ix, awaited)
  }

  /** Keeps the entry until its queued frames can be dispatched. */
  attach(awaited: AwaitedChannel): void {
    const { status } = awaited
    assert(status.tag === 'waiting' && status.result.tag === 'pending')
    awaited.status = { tag: 'attached', frames: status.result.frames }
    this.attachedCount++
  }

  /** Reports the timeout or failed attach and retains the index while a RECONCILE names it. */
  expire(awaited: AwaitedChannel): void {
    const { status } = awaited
    assert(status.tag === 'waiting' && status.result.tag === 'pending')
    this.drainHeld(awaited)
    awaited.status = { tag: 'expired' }
    awaited.entry.sender.send(encode.attachResult(awaited.open.ix, null))
  }

  hold(awaited: AwaitedChannel, frame: ChannelFrame, bytes: number): void {
    const { status } = awaited
    if (status.tag === 'attached') status.frames.push({ frame, bytes })
    else {
      assert(status.tag === 'waiting' && status.result.tag === 'pending')
      status.result.frames.push({ frame, bytes })
    }
    this.backlog.add(awaited.open.ix, bytes, 1)
  }

  /** Drops the frames and keeps the refusal for registration, even if the wire closes. */
  refuse(awaited: AwaitedChannel, cause: RefusalCause): void {
    this.drainHeld(awaited)
    this.delete(awaited)
    if (awaited.status.tag === 'waiting') awaited.status.result = { tag: 'refused', cause }
  }

  refuseAll(cause: RefusalCause): void {
    for (const awaited of this.byIx.values()) this.refuse(awaited, cause)
  }

  /** Removes the entry and returns its frames for dispatch or transfer. */
  take(awaited: AwaitedChannel): HeldFrame[] {
    this.delete(awaited)
    return this.drainHeld(awaited)
  }

  private drainHeld({ status, open }: AwaitedChannel): HeldFrame[] {
    let frames: HeldFrame[]
    if (status.tag === 'attached') {
      frames = status.frames
      status.frames = []
    } else if (status.tag === 'waiting' && status.result.tag === 'pending') {
      frames = status.result.frames
      status.result.frames = []
    } else {
      return NOTHING_HELD
    }
    if (frames.length === 0) return NOTHING_HELD
    let bytes = 0
    for (const frame of frames) bytes += frame.bytes
    this.backlog.add(open.ix, -bytes, -frames.length)
    return frames
  }

  /** Keeps only the channel indexes named by the RECONCILE. */
  forgetUnnamed(open: ReconcileOpenEntry[]): void {
    if (this.byIx.size === 0) return
    const named = new Set(open.map((each) => each.ix))
    for (const [ix, awaited] of this.byIx) if (!named.has(ix)) this.forgetOne(awaited)
  }

  /** Removes the given channel indexes and their queued frames. */
  forget(ixes: number[]): void {
    for (const ix of ixes) {
      const awaited = this.byIx.get(ix)
      if (awaited) this.forgetOne(awaited)
    }
  }

  /** Cancels the registration wait and frees queued frames. */
  private forgetOne(awaited: AwaitedChannel): void {
    this.waits.stop(awaited)
    this.drainHeld(awaited)
    this.delete(awaited)
  }

  private delete(awaited: AwaitedChannel): void {
    this.byIx.delete(awaited.open.ix)
    if (awaited.status.tag === 'attached') this.attachedCount--
  }

  /** Cancels registration waits and frees the wire's queued frames. */
  stop(): void {
    for (const awaited of this.byIx.values()) {
      this.waits.stop(awaited)
      this.drainHeld(awaited)
    }
    this.byIx.clear()
    this.attachedCount = 0
  }
}

const NOTHING_HELD: HeldFrame[] = []

/** Tracks registration waits by channel ID in the order they started. */
class RegistrationWaits {
  private readonly byId = new Map<string, Set<AwaitedChannel>>()

  /** Starts a registration timer for the channel. */
  wait(awaited: AwaitedChannel, ttlMs: number): void {
    const { status } = awaited
    assert(status.tag === 'waiting' && status.timer === null)
    let waiting = this.byId.get(awaited.channelId)
    if (waiting === undefined) this.byId.set(awaited.channelId, (waiting = new Set()))
    waiting.add(awaited)
    status.timer = setTimeout(() => {
      const stopped = this.stop(awaited)
      // Each way out of the wait stops this timer first.
      assert(stopped)
      if (status.result.tag === 'refused') return
      awaited.entry.state.awaited.expire(awaited)
    }, ttlMs)
  }

  /** Returns whether registration must refuse the given channel. */
  refuses(id: string): boolean {
    for (const { status } of this.byId.get(id) ?? NONE) {
      if (status.tag === 'waiting' && status.result.tag === 'refused') return true
    }
    return false
  }

  /** Returns the current waits in start order. Their timers still need to be stopped. */
  take(id: string): Iterable<AwaitedChannel> {
    const waiting = this.byId.get(id)
    if (waiting === undefined) return NONE
    this.byId.delete(id)
    return waiting
  }

  /** Stops a registration timer and returns whether it was running. */
  stop(awaited: AwaitedChannel): boolean {
    const { status } = awaited
    if (status.tag !== 'waiting' || status.timer === null) return false
    clearTimeout(status.timer)
    status.timer = null
    const waiting = this.byId.get(awaited.channelId)
    if (waiting?.delete(awaited) && waiting.size === 0) this.byId.delete(awaited.channelId)
    return true
  }
}

const NONE: readonly AwaitedChannel[] = []
