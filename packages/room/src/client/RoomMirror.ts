export { RoomMirror }

import {
  joinedMember,
  leaveCauseFromWire,
  type MemberMetaUpdate,
  type MemberSnapshot,
  type RoomCtrlEnvelope,
  type RoomRosterEvent,
  type RoomSnapshotMetadata,
} from '../shared/protocol.js'
import { RoomModel, type RoomModelOwner, type SenderClaim } from '../shared/RoomModel.js'
import { RosterIntake } from './RosterIntake.js'
import { heldConnection, heldPresence } from './page.js'
import type { LeaveCause } from '../shared/leaveCause.js'
import type { Sender } from '../types.js'

/** The events that change who is in the room and its meta, which a mirror
 *  applies as they arrive. */
type MirrorEvent = RoomRosterEvent | Extract<RoomCtrlEnvelope, { __r: 'join' | 'leave' | 'p-meta' | 'update' }>

type RoomMirrorOptions = {
  /** The room as the response carried it, without the channel it came on. */
  snapshot: Omit<RoomSnapshotMetadata, 'channelId'>
  /** Every leave the model applies, after its views' callbacks. */
  onMemberLeft: (id: string, cause: LeaveCause) => void
  /** Each member meta the model applies, from an event, an accepted write, a stamp or a roster. */
  onMemberMeta: (id: string, update: MemberMetaUpdate) => void
}

/** A room's model as its server streams it to the page: the room the
 *  response carried, then its rosters in parts and its membership and meta
 *  events, over a connection that drops. */
class RoomMirror implements RoomModelOwner {
  readonly model: RoomModel
  private readonly rosters: RosterIntake
  readonly onMemberLeft: RoomMirrorOptions['onMemberLeft']
  readonly onMemberMeta: RoomMirrorOptions['onMemberMeta']

  constructor({ snapshot, onMemberLeft, onMemberMeta }: RoomMirrorOptions) {
    this.onMemberLeft = onMemberLeft
    this.onMemberMeta = onMemberMeta
    this.model = new RoomModel({
      roomId: snapshot.roomId,
      meta: snapshot.meta,
      seed: snapshot.members,
      metaSeq: snapshot.metaSeq,
      closed: snapshot.closed,
      owner: this,
    })
    this.rosters = new RosterIntake(this.model)
  }

  apply(event: MirrorEvent): void {
    switch (event.__r) {
      case 'roster':
        return this.rosters.part(event)
      case 'rewound':
        return this.model.forgetMetaSeqs()
      case 'join':
        this.model.applyJoin(joinedMember(event), event)
        return
      case 'leave':
        return this.model.applyLeave(event.id, leaveCauseFromWire(event))
      case 'p-meta':
        this.model.applyParticipantMeta(event.id, event)
        return
      case 'update':
        this.model.applyRoomUpdate(event)
        return
    }
  }

  /** The meta and identity of a message's sender: the newer of its stamp and the member's
   *  meta here, which a newer stamp updates first; for a member this side doesn't hold
   *  yet, its stamp or the roster still arriving (see `RoomModel.resolveSender`). */
  senderOf(stamp: SenderClaim): Pick<Sender, 'meta' | 'identity'> {
    const resolved = this.model.resolveSender(stamp)
    if (resolved.kind === 'snapshot') return resolved.sender
    return { meta: resolved.entry.meta.object, identity: resolved.entry.identity }
  }

  pendingMember(id: string): MemberSnapshot | undefined {
    return this.rosters.pending(id)
  }

  get rosterApplied(): Promise<void> | undefined {
    return this.rosters.applied
  }

  heldConnection(id: string): boolean | null {
    return heldConnection(id)
  }

  heldPresence(id: string): string | null {
    return heldPresence(id)
  }
}
