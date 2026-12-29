export { ClientParticipant, reportClientCallbackError }
export type { PageLink }

import { getOrCreate } from 'telefunc/__internal'
import type { TrackKey } from '../shared/binary.js'
import type { DemandChange, TrackWatch, TrackWatchState } from '../shared/protocol.js'
import { ParticipantBase, type MemberLink } from '../shared/ParticipantBase.js'
import { ownMethods } from '../shared/participantFields.js'
import { heldConnectionChanged, holdRoomOpen, letGoOfMember, releaseRoom } from './page.js'
import { applyChange } from '../utils/sets.js'
import type { LeaveCause } from '../shared/leaveCause.js'
import type { LocalParticipant, Sender } from '../types.js'

/** Where a page's participant acts, and the room it lists the other participants by: the
 *  room it joined through (`ClientRoomHandle`), or, for one a telefunction returned
 *  alone, its own channel (`LoneMember`). */
interface PageLink extends MemberLink {
  /** Whether the participant's channel is connected. */
  readonly isConnected: boolean
  /** The sender of a message to the participant, live, where its link has a room of its own. */
  resolveSender(id: string): Sender | null
  /** A package's message to the participant, for its field on the page's rooms of its room. */
  deliverPrivate(field: string, from: string, data: unknown): void
  /** The participant's presence changed, which the link reads and sends at its tick. */
  presenceChanged(): void
}

/** A page's `LocalParticipant`: joined through a room the page holds, or
 *  returned alone by a telefunction. */
class ClientParticipant extends ParticipantBase<PageLink> {
  private readonly watches = new Map<TrackKey, { watchers: Set<string>; pages: Set<string> }>()
  /** Weak: the room reaches this member, so a strong one would hold the room open for good. */
  private handle: WeakRef<LocalParticipant> | null = null

  get isConnected(): boolean {
    return !this._left && this.link.isConnected
  }

  /** Holds the room it joined through open, as a listener on that room does. */
  override listen(...args: Parameters<LocalParticipant['listen']>): () => void {
    const stop = super.listen(...args)
    if (this._left) return stop
    return this.link.remotes.holding(stop)
  }

  override _onDisconnected(): void {
    heldConnectionChanged(this.id, true)
    super._onDisconnected()
  }

  override _onReconnected(): void {
    heldConnectionChanged(this.id, false)
    super._onReconnected()
  }

  override _onLeft(cause: LeaveCause): void {
    super._onLeft(cause)
    letGoOfMember(this)
    const handle = this.handle?.deref()
    if (handle) releaseRoom(handle)
  }

  /** @internal The page's handle of a member its room's `join()` returns: it
   *    holds the room open until the member
   *  leaves, and nothing in the room reaches it. */
  _handOut(joining: Promise<LocalParticipant>): LocalParticipant {
    const bound = new Map<PropertyKey, unknown>()
    const handle = new Proxy<LocalParticipant>(this, {
      get(target, prop) {
        const value: unknown = Reflect.get(target, prop, target)
        if (typeof value !== 'function') return value
        // What a package's method keeps of `me` holds the room open too
        const self = Object.hasOwn(ownMethods, prop) ? handle : target
        return getOrCreate(bound, prop, () => value.bind(self))
      },
    })
    if (this._left) return handle
    holdRoomOpen(handle, joining)
    this.handle = new WeakRef(handle)
    return handle
  }

  /** @internal As the room's stub last told the page. */
  get _watches(): ReadonlyMap<TrackKey, TrackWatch> {
    return this.watches
  }

  /** @internal Who receives one of its tracks changed. */
  _applyDemand(track: TrackKey, change: DemandChange): void {
    const watch = getOrCreate(this.watches, track, () => ({
      watchers: new Set<string>(),
      pages: new Set<string>(),
    }))
    applyChange(watch.watchers, change)
    applyChange(watch.pages, change.pages)
    if (watch.watchers.size === 0 && watch.pages.size === 0) this.watches.delete(track)
    this._demandStale(track)
    this._changed()
  }

  /** @internal Who receives each of its tracks, whole, as a holder hears
   *    it when it attaches again. */
  _applyDemandState(tracks: TrackWatchState[]): void {
    this.watches.clear()
    for (const { track, watchers, pages } of tracks) {
      this.watches.set(track, { watchers: new Set(watchers), pages: new Set(pages) })
    }
    this._demandStale()
    this._changed()
  }

  protected override _resolveSender(id: string): Sender | null {
    // A sync read: delivery must not wait on I/O.
    return this.link.resolveSender(id)
  }

  protected _deliverPrivate(field: string, from: string, data: unknown): void {
    this.link.deliverPrivate(field, from, data)
  }

  protected _sendPresence(): void {
    this.link.presenceChanged()
  }

  protected _reportError(err: unknown): void {
    reportClientCallbackError(err)
  }
}

function reportClientCallbackError(err: unknown): void {
  if (err instanceof Error) console.error('[telefunc:room-error]', err)
  else console.error('[telefunc:room-error]', new Error(String(err)))
}
