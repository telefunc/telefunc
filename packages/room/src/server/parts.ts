export { openPart, closePart, roomIncarnationOf }

// What `__internalServer.ts` calls once Room's server code is loaded.

import { getRoomPlane } from '../backend/plane.js'
import { assertUsage } from '../utils/assert.js'
import { assertIsNotBrowser } from '../utils/assertIsNotBrowser.js'
import type { RoomIncarnationId } from './common/protocol.js'
import type { PartOwner, RoomPart } from './lifecycle/RoomPart.js'
import type { RoomReplica } from './RoomReplica.js'
import { ServerRoom } from './room.js'
import * as store from './store/part.js'
assertIsNotBrowser()

function openPart(room: unknown, name: string, owner: PartOwner): Promise<RoomPart | null> {
  return replicaOf(room).openPart(name, owner)
}

function closePart(room: unknown, name: string): Promise<void> {
  const { incarnation } = replicaOf(room)
  return store.closePart(getRoomPlane().direct, incarnation, name)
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
