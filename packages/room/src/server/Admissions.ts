export { Admission, Admissions }
export type { AdmissionsOwner }

import { markHandled } from 'telefunc/__internal'
import { getRoomPlane } from '../backend/plane.js'
import { assert } from '../utils/assert.js'
import { assertIsNotBrowser } from '../utils/assertIsNotBrowser.js'
import type { NormalizedJoinOptions } from '../shared/arguments.js'
import { participantLeftError, roomClosedError } from '../shared/errors.js'
import type { RoomCtrlEnvelope } from '../shared/protocol.js'
import type { RoomModel } from '../shared/RoomModel.js'
import type { RoomReplica } from './RoomReplica.js'
import type { RoomHosting } from './lifecycle/RoomHosting.js'
import { runAfterHook } from './RoomWrites.js'
import { pageRule, type Actor, type PermissionsOwner } from './PageRules.js'
import { reportRoomError } from './common/reportRoomError.js'
import { eachInFlight } from './store/inFlight.js'
import { evictMember, joinMember } from './store/members.js'
import { reapAndResolveIdentity } from './store/roster.js'
import type { RoomStore } from '../backend/RoomStore.js'
import type { LeaveCause, ParticipantMeta, Unique } from '../types.js'
assertIsNotBrowser()

type AdmissionOptions = Omit<NormalizedJoinOptions, 'selfDelivery'> & { actor: Actor }

/** A join through one handle: the page's rule running, then under way once its holder took the
 *  member, until its join applies or it is given up, as the member left, its holder
 *  detached or the room closed (`abandoned`). */
class Admission {
  readonly id = crypto.randomUUID()
  readonly joinedAt = Date.now()
  readonly actor: Actor
  readonly meta: ParticipantMeta
  readonly identity: string | null
  readonly hidden: boolean
  readonly unique: Unique | null
  private _abandoned = false

  constructor({ actor, meta, identity, hidden, unique }: AdmissionOptions) {
    this.actor = actor
    this.meta = meta
    this.identity = identity
    this.hidden = hidden
    this.unique = unique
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
interface AdmissionsOwner extends PermissionsOwner {
  /** Whether a holder here holds member `id`. */
  holds(id: string): boolean
  /** Member `id`'s join applied. */
  joined(id: string): void
}

type AdmissionsOptions = {
  owner: AdmissionsOwner
  replica: RoomReplica
  /** Hosts the members the handle admits, and evicts again one whose eviction failed. */
  hosting: RoomHosting
}

/** One handle's joins, from the page's rule to a committed member, and each one's rollback. A
 *  join is three awaits against a store that can stall or lose a reply, during which the
 *  holder can detach and the room can close. */
class Admissions {
  private readonly owner: AdmissionsOwner
  private readonly replica: RoomReplica
  private readonly hosting: RoomHosting
  /** The admissions under way, whose members the heartbeat leaves alone, and their
   *  holder's detach doesn't evict. */
  private readonly underWay = new Map<string, Admission>()

  constructor({ owner, replica, hosting }: AdmissionsOptions) {
    this.owner = owner
    this.replica = replica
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

  /** Both join paths, as steps of the call `store` is of: a page's passes its rule, then that
   *  of the meta it chose, the holder takes the member, then the member commits. Its after-join
   *  hook runs once that call answered (`afterJoin()`). False where the identity of a unique
   *  one is taken. */
  async admit(store: RoomStore, admission: Admission, hold: () => void): Promise<boolean> {
    const { actor, id, meta, identity } = admission
    const checkJoin = pageRule(this.owner, 'join', actor)
    if (checkJoin !== null) await checkJoin({ id, meta, identity })
    if (Object.keys(meta).length > 0) {
      const checkMeta = pageRule(this.owner, 'meta', actor)
      if (checkMeta !== null) await checkMeta({ id, meta: null, identity }, meta)
    }
    if (!(await this.freeIdentity(store, admission))) return false
    hold()
    return await this.commitAdmission(store, admission)
  }

  /** The after-join hook of `admission`, which committed: app code after its call answered. */
  async afterJoin({ id, meta, identity, joinedAt, hidden }: Admission): Promise<void> {
    if (hidden) return // a hidden participant has no post-join hook
    const onAfterJoin = this.owner.permissions?.onAfterJoin
    if (onAfterJoin) await runAfterHook(() => onAfterJoin({ id, meta, identity }, { joinedAt }))
  }

  /** Makes way for a unique admission: `'replace'` removes who has its identity. False where
   *  `'reject'` finds someone. The join itself decides between two that ask at once. */
  private async freeIdentity(store: RoomStore, { identity, unique }: Admission): Promise<boolean> {
    if (unique === null) return true
    assert(identity !== null)
    const { incarnation } = this.replica
    const members = await reapAndResolveIdentity(store, incarnation, identity)
    if (unique === 'reject') return members.length === 0
    const cause = { type: 'removed', reason: 'replaced' } as const
    await eachInFlight(members, ({ id }) => evictMember(store, incarnation, id, cause))
    return true
  }

  /** The member's inbox delivers before its record is durable, and the join is
   *  announced after, so no DM or event is lost. */
  private async commitAdmission(store: RoomStore, admission: Admission): Promise<boolean> {
    const { id, meta, identity, joinedAt, hidden, unique } = admission
    const join: Extract<RoomCtrlEnvelope, { __r: 'join' }> = { __r: 'join', id, meta, joinedAt }
    if (identity !== null) join.identity = identity
    if (hidden) join.hidden = true
    this.underWay.set(id, admission)
    // A holder that detached during the rule took nothing, and a room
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
      const joining = joinMember(
        store,
        this.replica.incarnation,
        this.hosting.lease,
        { join, unique: unique !== null },
        options,
      )
      const joined = await joining.catch((error: unknown) => {
        admission.assertLive(this.model)
        throw error
      })
      if (!joined) {
        this.underWay.delete(id)
        this.model.applyLeave(id, { type: 'left' })
        return false
      }
      // An inbox that fails after the join was written tells the join may have
      // run, though the member is then evicted.
      await inbox.ready
      admission.assertLive(this.model)
      this.underWay.delete(id)
      this.replica.applyControl(join)
      this.owner.joined(id)
      return true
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
