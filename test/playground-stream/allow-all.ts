export { allowAll }

import { Room, type ParticipantMeta, type PresenceState, type RoomMeta } from '@telefunc/room'

/** `room`, in which any page it is returned to may do everything: Room refuses a page what a room doesn't allow. */
function allowAll<M extends RoomMeta, P extends ParticipantMeta, Pub, Pres extends PresenceState>(
  room: Room<M, P, Pub, Pres>,
): Room<M, P, Pub, Pres> {
  Room.allow(room, { join: true, publish: true, send: true, meta: true, presence: true })
  return room
}
