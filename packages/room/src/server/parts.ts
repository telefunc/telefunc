export { openPart, closePart, roomIncarnationOf }

// What a package built on Room keeps in a room beside its people (`RoomPart`).

import { getRoomPlane } from '../backend/plane.js'
import { isRoomError } from '../shared/RoomError.js'
import { assertUsage } from '../utils/assert.js'
import { assertIsNotBrowser } from '../utils/assertIsNotBrowser.js'
import type { RoomIncarnationId } from './common/protocol.js'
import type { PartOwner, RoomPart } from './lifecycle/RoomPart.js'
import { openConfig } from './lanes/lanes.js'
import { RoomReplica } from './RoomReplica.js'
import { ServerRoom } from './room.js'
import * as store from './store/part.js'
assertIsNotBrowser()

function openPart(room: unknown, name: string, owner: PartOwner): Promise<RoomPart | null> {
  return replicaOf(room).openPart(name, owner)
}

/** Closes the part `name` of the room `id`, unless it can't be saved: it throws then. Without that room, nobody has it
 *  open. */
async function closePart(id: string, name: string): Promise<void> {
  await getRoomPlane().call(async (call) => {
    const config = openConfig(await call.reads.readHead(id))
    if (config === null) return
    try {
      await RoomReplica.of(config.inc)?.handInParts(name)
      await store.savePart(call, { id, inc: config.inc }, name)
      await store.closePart(call, { id, inc: config.inc }, name)
    } catch (error) {
      // A room that closed took its parts with it
      if (isRoomError(error) === false) throw error
    }
  })
}

function roomIncarnationOf(room: unknown): RoomIncarnationId {
  return replicaOf(room).incarnation
}

function replicaOf(room: unknown): RoomReplica {
  assertUsage(
    ServerRoom.isServerRoom(room),
    'Pass a room obtained from Room.get(), Room.create() or Room.getOrCreate()',
  )
  return ServerRoom.handleOf(room).replica
}
