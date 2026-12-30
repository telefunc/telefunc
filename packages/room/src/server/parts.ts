export { openPart, closeParts, roomIncarnationOf }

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
import { eachInFlight } from './store/inFlight.js'
import { closePart, hostedParts } from './store/part.js'
assertIsNotBrowser()

function openPart(room: unknown, name: string, owner: PartOwner): Promise<RoomPart | null> {
  return replicaOf(room).openPart(name, owner)
}

/** Closes the parts `names` of the room `id`, or all that servers have open. Without that room, none is. */
async function closeParts(id: string, names?: string[]): Promise<void> {
  const { direct } = getRoomPlane()
  const config = openConfig(await direct.reads.readHead(id))
  if (config === null) return
  const room = { id, inc: config.inc }
  try {
    names ??= await hostedParts(direct, room)
    await eachInFlight(names, async (name) => {
      await RoomReplica.of(room.inc)?.handInPart(name)
      await closePart(direct, room, name)
    })
  } catch (error) {
    // A room that closed took its parts with it
    if (!isRoomError(error)) throw error
  }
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
