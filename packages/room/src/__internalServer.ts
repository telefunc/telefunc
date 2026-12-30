// For packages built on Room, never for apps: what a package keeps in a room beside its people, such as a document.
// Room's server code is loaded once there is a room to pass.
export { openPart, closePart, roomIncarnationOf }
export type { RoomPart, PartOwner, PartEnd } from './server/lifecycle/RoomPart.js'
export type { RoomOrId } from './server/roomId.js'

import { loadRoomServer } from './server/load.js'
import type { RoomIncarnationId } from './server/common/protocol.js'
import type { PartOwner, RoomPart } from './server/lifecycle/RoomPart.js'
import { roomIdOf, type RoomOrId } from './server/roomId.js'

/** The room's id, and the id of its life, from its creation until it closes. */
async function roomIncarnationOf(room: unknown): Promise<RoomIncarnationId> {
  const server = await loadRoomServer()
  return server.roomIncarnationOf(room)
}

/** Opens the part `name` of `room` on this server, until its `leave()`; null while it is being closed. */
async function openPart(room: unknown, name: string, owner: PartOwner): Promise<RoomPart | null> {
  const server = await loadRoomServer()
  return await server.openPart(room, name, owner)
}

/** Ends the part `name` of `room` on every server that has it open. Waits for the current host to leave
 *  or the close deadline to pass. Previous hosts may still be saving when it resolves. */
async function closePart(room: RoomOrId, name: string): Promise<void> {
  const server = await loadRoomServer()
  await server.closeParts(roomIdOf(room), [name])
}
