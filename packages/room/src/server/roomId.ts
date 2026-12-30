export { roomIdOf }
export type { RoomOrId }

import type { Room } from '../types.js'

/** What a function that asks for a room takes: the room or its ID. */
type RoomOrId = Room<any, any, any, any> | string

function roomIdOf(room: RoomOrId): string {
  if (typeof room === 'object') return room.id
  return room
}
