export { leaseTtlMs, outOfTouchMs, demandTtlMs }

import { getRoomPlane } from '../../backend/plane.js'

// How long a server that stays silent counts as there, by how often the backend has it
// check in (`RoomDriver.checkInMs`).

/** A server's lease in a room lapses only after a check-in was missed, and the next one
 *  is a minute late. */
function leaseTtlMs(): number {
  return getRoomPlane().checkInMs * 2 + 60_000
}

/** A server that heard nothing of the leases for this long may have been in an outage of
 *  the store with all the others. A shorter one lets no lease lapse that was renewed at
 *  the last check-in before it. */
function outOfTouchMs(): number {
  return getRoomPlane().checkInMs + 30_000
}

/** What a server told of its demand lapses once it missed a check-in, and the next. */
function demandTtlMs(): number {
  return getRoomPlane().checkInMs * 2 + 30_000
}
