export { Admission, Admissions }
export type { AdmissionsOwner }

import { markHandled } from 'telefunc/__internal'
import { getRoomPlane } from '../backend/plane.js'
import { assertIsNotBrowser } from '../utils/assertIsNotBrowser.js'
import { participantLeftError, roomClosedError } from '../shared/errors.js'
import type { RoomCtrlEnvelope } from '../shared/protocol.js'
import type { RoomModel } from '../shared/RoomModel.js'
import type { RoomReplica } from './RoomReplica.js'
import type { LanePlan } from './lanes/LanePlan.js'
import type { RoomHosting } from './lifecycle/RoomHosting.js'
import { runAfterHook, type RoomWritesOwner } from './RoomWrites.js'
import { openConfig } from './lanes/lanes.js'
import { reportRoomError } from './common/reportRoomError.js'
import { evictMember, joinMember } from './store/members.js'
import type { RoomStore } from '../backend/RoomStore.js'
import type { LeaveCause, ParticipantMeta } from '../types.js'
assertIsNotBrowser()

type AdmissionOptions = { meta: ParticipantMeta; identity: string | null; hidden: boolean }

/** A join through one handle: a guard running, then under way once its holder took the
 *  member, until its join applies or it is given up, as the member left, its holder
 *  detached or the room closed (`abandoned`). */
class Admission {
  readonly id = crypto.randomUUID()
  readonly joinedAt = Date.now()
  readonly meta: ParticipantMeta
  readonly identity: string | null
  readonly hidden: boolean
  private _abandoned = false

  constructor({ meta, identity, hidden }: AdmissionOptions) {
    this.meta = meta
    this.identity = identity
    this.hidden = hidden
  }

  get abandoned(): boolean {
    return this._abandoned
  }

  /** Gives the join up; false once it was. */
  abandon(): boolean {
    if (this._abandoned) return false
    this._abandoned = true
    return true
  }

  /** Throws once abandoned: the room closed, or the member left. */
  assertLive(room: { roomId: string; closed: boolean }): void {
    if (!this._abandoned) return
    if (room.closed) throw roomClosedError(room.roomId)
    throw participantLeftError()
  }
}

/** What a handle's joins ask of it. */
interface AdmissionsOwner extends RoomWritesOwner {
  /** Whether a holder here holds member `id`. */
  holds(id: string): boolean
  /** Member `id`'s join applied. */
  joined(id: string): void
}

type AdmissionsOptions = {
  owner: AdmissionsOwner
  replica: RoomReplica
  lanePlan: LanePlan
  /** Hosts the members the handle admits, and evicts again one whose eviction failed. */
  hosting: RoomHosting
}

/** One handle's joins, from its guard to a committed member, and each one's rollback. A
 *  join is three awaits against a store that can stall or lose a reply, during which the
 *  holder can detach and the room can close. */
class Admissions {
  private readonly owner: AdmissionsOwner
  private readonly replica: RoomReplica
  private readonly lanePlan: LanePlan
  private readonly hosting: RoomHosting
  /** The admissions under way, whose members the heartbeat leaves alone, and their
   *  holder's detach doesn't evict. */
  private readonly underWay = new Map<string, Admission>()

  constructor({ owner, replica, lanePlan, hosting }: AdmissionsOptions) {
    this.owner = owner
    this.replica = replica
    this.lanePlan = lanePlan
    this.hosting = hosting
  }

  private get model(): RoomModel {
    return this.replica.model
  }

  /** Whether member `id`'s join is under way. */
  has(id: string): boolean {
    return this.underWay.has(id)
  }

  /** Member `id` left, its holder detached or the room closed: its join, if
   *  under way, is given up. True where this gave it up: the admission still owned
   *  the member, which it then rolls back itself. */
  abandon(id: string): boolean {
    return this.underWay.get(id)?.abandon() ?? false
  }

  abandonAll(): void {
    for (const admission of this.underWay.values()) admission.abandon()
  }

  /** Both join paths, as steps of the call `store` is of: the guard passes, the
   *  holder takes the member, then the member commits. Its after-join hook runs once
   *  that call answered (`afterJoin()`). */
  async admit(store: RoomStore, admission: Admission, hold: () => void): Promise<void> {
    const { id, meta, identity, hidden } = admission
    const { incarnation } = this.replica
    const onBeforeJoin = this.owner.guards?.onBeforeJoin
    if (!hidden && onBeforeJoin) {
      // With no control lane, this handle hears of no close, however old it is: a
      // closed room doesn't get its guard run.
      const { id: roomId, inc } = incarnation
      const closed = !this.lanePlan.observing && openConfig(await store.reads.readHead(roomId), inc) === null
      if (closed) throw roomClosedError(roomId)
      await onBeforeJoin({ id, meta, identity })
    }
    hold()
    await this.commitAdmission(store, admission)
  }

  /** The after-join hook of `admission`, which committed: app code after its call answered. */
  async afterJoin({ id, meta, identity, joinedAt, hidden }: Admission): Promise<void> {
    if (hidden) return // a hidden participant has no post-join hook
    const onAfterJoin = this.owner.guards?.onAfterJoin
    if (onAfterJoin) await runAfterHook(() => onAfterJoin({ id, meta, identity }, { joinedAt }))
  }

  /** The member's inbox delivers before its record is durable, and the join is
   *  announced after, so no DM or event is lost. */
  private async commitAdmission(store: RoomStore, admission: Admission): Promise<void> {
    const { id, meta, identity, joinedAt, hidden } = admission
    const join: Extract<RoomCtrlEnvelope, { __r: 'join' }> = { __r: 'join', id, meta, joinedAt }
    if (identity !== null) join.identity = identity
    if (hidden) join.hidden = true
    this.underWay.set(id, admission)
    // A holder that detached during the guard took nothing, and a room
    // that closed meanwhile takes no one.
    if (!this.owner.holds(id) || this.model.closed) admission.abandon()
    try {
      // The member's inbox delivers (within the horizon) before its join
      // applies, which the driver sees to.
      const inbox = { member: id, ready: this.replica.openInbox(id) }
      // Awaited once the join applied; where the join fails, that failure is the admission's.
      void markHandled(inbox.ready)
      admission.assertLive(this.model)
      // The member's record and its join event are one write, so its leave
      // always follows its join. Not sent once the admission was abandoned,
      // whose own error it then rejects with.
      const options = { inbox, wanted: () => !admission.abandoned }
      const joining = joinMember(store, this.replica.incarnation, this.hosting.lease, join, options)
      await joining.catch((error: unknown) => {
        admission.assertLive(this.model)
        throw error
      })
      // An inbox that fails after the join was written tells the join may have
      // run, though the member is then evicted.
      await inbox.ready
      admission.assertLive(this.model)
      this.underWay.delete(id)
      this.replica.applyControl(join)
      this.owner.joined(id)
    } catch (error) {
      // A member write that rejected may still have committed, its reply lost; evicting
      // an absent member only reads. In an open room only a detach of the holder, or a
      // removal that already evicted the member, abandons it.
      const lost = admission.abandoned && !this.model.closed
      let cause: LeaveCause
      if (lost) cause = { type: 'disconnected' }
      else cause = { type: 'left' }
      await this.evictOrLater(id, cause)
      this.underWay.delete(id)
      this.model.applyLeave(id, cause)
      throw error
    }
  }

  /** Evicts member `id`; where that fails, the failure is reported and the
   *  heartbeat evicts it again. */
  async evictOrLater(id: string, cause: LeaveCause): Promise<void> {
    try {
      await getRoomPlane().call((store) => evictMember(store, this.replica.incarnation, id, cause))
    } catch (error) {
      reportRoomError(error)
      this.hosting.evictLater(id)
    }
  }
}
