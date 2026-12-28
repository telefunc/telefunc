export { getRoomPlane, ROOM_PLANE }

import { backendPlane, planeKey, type PlaneDefinition } from 'telefunc/__internal'
import { reportLaneLost } from '../server/common/config.js'
import { ROOM_HEARTBEAT_INTERVAL_MS } from '../server/common/constants.js'
import { publishedBytes } from '../server/lanes/lanes.js'
import type { RoomDriver, RoomPlaneKey, RoomPlaneKit } from './contract.js'
import { CELL_PAGE_SIZE, DIRECTORY_PAGE_SIZE, cellSelection, retainedSelection } from './contract.js'
import { decodeLaneKey, encodeLaneKey, everyMemberLaneKey, everyTrackLaneKey } from './laneKey.js'
import { MemoryRoomDriver } from './MemoryRoomDriver.js'
import { OPERATION_COMMIT_LANE, beforeOperation, recordOperation } from './operation.js'
import { RoomPlane } from './RoomPlane.js'

const ROOM_PLANE = planeKey<RoomPlaneKey>('telefunc.room.plane')

/** What a backend's Room driver, built outside this package, keys and pages Room's
 *  data and records its operations by. */
const kit: RoomPlaneKit = {
  encodeLaneKey,
  decodeLaneKey,
  everyMemberLaneKey,
  everyTrackLaneKey,
  CELL_PAGE_SIZE,
  DIRECTORY_PAGE_SIZE,
  cellSelection,
  retainedSelection,
  recordOperation,
  beforeOperation,
  OPERATION_COMMIT_LANE,
  reportLaneLost,
  publishedBytes,
  CHECK_IN_MS: ROOM_HEARTBEAT_INTERVAL_MS,
}

const roomPlane: PlaneDefinition<RoomPlaneKit, RoomDriver, RoomPlane> = {
  name: 'Room',
  key: ROOM_PLANE,
  kit,
  memoryDriver: () => new MemoryRoomDriver(),
  create: (driver) => new RoomPlane({ driver }),
}

/** The Room plane of the installed backend, the in-memory one when the process installed none. */
function getRoomPlane(): RoomPlane {
  return backendPlane(roomPlane)
}
