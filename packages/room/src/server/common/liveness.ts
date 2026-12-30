export { leaseTtlMs, lastCallMs }

import { getRoomPlane } from '../../backend/plane.js'

// How long a server that stays silent counts as there, by how often the backend has it
// check in (`RoomDriver.checkInMs`).

/** A server's lease in a room, and what it told of its demand, lapse only after a check-in
 *  was missed, and the next one is half a minute late. */
function leaseTtlMs(): number {
  return getRoomPlane().checkInMs * 2 + 30_000
}

/** What a lapsed lease gets once more before it is ended: time for its server's next
 *  check-in. A second less than one, so the next check-in of the server that found it
 *  lapsed ends it, where the whole interval would have it come just too early. */
function lastCallMs(): number {
  return getRoomPlane().checkInMs - 1_000
}
