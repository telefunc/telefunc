export { SessionRegistry }
export type { ChannelHandle, Session }

import type { ServerChannel } from './ServerChannel.js'
import type { IndexedPeer } from './IndexedPeer.js'
import type { WireEntry } from './ChannelMux.js'
import type { SessionCause } from '../endCause.js'
import { DeadlineTimer } from '../DeadlineTimer.js'

/** A channel's index and current peer in its session. */
type ChannelHandle = { channel: ServerChannel; ix: number; peer: IndexedPeer | null }

/** The page's channels and the wire currently authorized to dispatch their frames. */
type Session = {
  readonly id: string
  readonly channels: Map<number, ChannelHandle>
  holder: WireEntry | null
  /** The highest connection attempt that took this session. Older attempts cannot take it back. */
  high: number
}

/** The terminal result and latest attempt kept for a removed session until its fixed deadline. */
type KeptEnd = {
  readonly end: SessionCause | 'retired'
  high: number
  readonly leavesAt: number
}

type SessionRegistryOptions = {
  /** Computes a retired session's deadline on the performance clock. */
  retiredLeavesAt: () => number
}

/** Indexes sessions by ID and channel. Retains terminal results until the reconnect window expires. */
class SessionRegistry {
  private readonly bySession = new Map<string, Session>()
  private readonly byChannel = new Map<string, Map<string, number>>()
  private readonly kept = new Map<string, KeptEnd>()
  private readonly sweep = new DeadlineTimer({ unref: true })
  /** The deadline armed on the sweep timer. */
  private sweepAt: number | null = null
  private readonly retiredLeavesAt: () => number

  constructor({ retiredLeavesAt }: SessionRegistryOptions) {
    this.retiredLeavesAt = retiredLeavesAt
  }

  /** Records the first terminal result for a session. */
  keepEnd(sessionId: string, end: KeptEnd['end'], high: number, leavesAt: number): void {
    if (this.keptOf(sessionId) !== undefined) return
    // Workerd can drop timers when the request that armed them ends.
    if (this.sweepAt !== null && this.sweepAt <= performance.now()) this.drain()
    // Reinsert an expired record to keep the map ordered by deadline.
    this.kept.delete(sessionId)
    this.kept.set(sessionId, { end, high, leavesAt })
    if (this.kept.size === 1) this.waitFor(leavesAt)
  }

  /** Returns the terminal record if it is still live. */
  keptOf(sessionId: string): KeptEnd | undefined {
    const kept = this.kept.get(sessionId)
    return kept !== undefined && performance.now() < kept.leavesAt ? kept : undefined
  }

  /** Lets a newer connection attempt reopen the retired session. */
  revive(sessionId: string): void {
    this.kept.delete(sessionId)
  }

  /** Frees the records whose instant passed, oldest first, and waits for the first one that is not yet due. */
  private readonly drain = (): void => {
    this.sweepAt = null
    const now = performance.now()
    for (const [sessionId, { leavesAt }] of this.kept) {
      if (leavesAt > now) return this.waitFor(leavesAt)
      this.kept.delete(sessionId)
    }
  }

  private waitFor(at: number): void {
    this.sweepAt = at
    this.sweep.arm(at, this.drain)
  }

  get(sessionId: string): Session | undefined {
    return this.bySession.get(sessionId)
  }

  /** Raises the session's highest attempt to `attempt`, live or kept, and returns the session if it is live. */
  advanceAttempt(sessionId: string, attempt: number): Session | undefined {
    const session = this.bySession.get(sessionId)
    if (session !== undefined) {
      session.high = Math.max(session.high, attempt)
      return session
    }
    const kept = this.keptOf(sessionId)
    if (kept !== undefined) kept.high = Math.max(kept.high, attempt)
    return undefined
  }

  /** A new session under `sessionId`, which no wire holds yet. */
  create(sessionId: string): Session {
    const session: Session = { id: sessionId, channels: new Map(), holder: null, high: 0 }
    this.bySession.set(sessionId, session)
    return session
  }

  /** The index the session holds channel `channelId` at. */
  indexOf(sessionId: string, channelId: string): number | undefined {
    return this.byChannel.get(channelId)?.get(sessionId)
  }

  /** Replaces the session's channels with `handles`, and returns those it had. */
  setChannels(session: Session, handles: Iterable<ChannelHandle>): Map<number, ChannelHandle> {
    const previous = new Map(session.channels)
    for (const handle of previous.values()) this.unbind(session.id, handle)
    session.channels.clear()
    for (const h of handles) this.add(session, h)
    this.dropIfEmpty(session)
    return previous
  }

  add(session: Session, h: ChannelHandle): void {
    session.channels.set(h.ix, h)
    if (this.bySession.get(session.id) !== session) this.bySession.set(session.id, session)
    let bindings = this.byChannel.get(h.channel.id)
    if (!bindings) {
      bindings = new Map()
      this.byChannel.set(h.channel.id, bindings)
    }
    bindings.set(session.id, h.ix)
  }

  /** Removes the channel at this index and retires the session if it is empty and detached. */
  remove(session: Session, ix: number): ChannelHandle | undefined {
    const handle = session.channels.get(ix)
    if (handle === undefined) return undefined
    session.channels.delete(ix)
    this.unbind(session.id, handle)
    this.dropIfEmpty(session)
    return handle
  }

  /** Removes a detached session and returns its channels so the mux can close them. */
  removeSession(session: Session): Map<number, ChannelHandle> {
    if (this.bySession.get(session.id) === session) this.retire(session)
    const channels = new Map(session.channels)
    for (const handle of channels.values()) this.unbind(session.id, handle)
    session.channels.clear()
    return channels
  }

  /** Unbinds the channel from every session it is in, and returns where it was. */
  removeChannel(channelId: string): { session: Session; ix: number }[] {
    const bindings = this.byChannel.get(channelId)
    if (!bindings) return []
    this.byChannel.delete(channelId)
    const removed: { session: Session; ix: number }[] = []
    for (const [sessionId, ix] of bindings) {
      const session = this.bySession.get(sessionId)
      if (!session) continue
      session.channels.delete(ix)
      removed.push({ session, ix })
      this.dropIfEmpty(session)
    }
    return removed
  }

  private unbind(sessionId: string, handle: ChannelHandle): void {
    const bindings = this.byChannel.get(handle.channel.id)
    bindings?.delete(sessionId)
    if (bindings?.size === 0) this.byChannel.delete(handle.channel.id)
  }

  dropIfEmpty(session: Session): void {
    if (session.channels.size === 0 && session.holder === null && this.bySession.get(session.id) === session) {
      this.retire(session)
    }
  }

  /** Records a session as retired unless a terminal result is already present. */
  private retire(session: Session): void {
    this.bySession.delete(session.id)
    this.keepEnd(session.id, 'retired', session.high, this.retiredLeavesAt())
  }
}
