export { isLossyCommit, isMessageLane, laneRoute, laneSlot, routeScope, incarnationOf, encodeRelays, decodeRelays }

import type { BroadcastRoute } from 'telefunc/__internal'
import { ROOM_CLOUDFLARE_PREFIX } from '../server/common/constants.js'
import { encodeLaneKey } from '../backend/laneKey.js'
import type { CommitOptions, LaneId } from '../backend/contract.js'
import { assert } from '../utils/assert.js'

// A session's subscription to a lane is a scope it takes on its connection to the room's
// authority (core's `ServerConnection.ts`). Scopes are an incarnation's, so a recreated
// room's lanes are never an earlier one's.

function routeScope(inc: string, laneKey: string): string {
  return JSON.stringify([inc, laneKey])
}

/** The incarnation a scope is of. */
function incarnationOf(scope: string): string {
  const [inc]: unknown[] = JSON.parse(scope)
  assert(typeof inc === 'string')
  return inc
}

/** The Broadcast route a session's subscription to a lane takes the lane's frames on; an
 *  incarnation id is unique, so it names the lane across rooms. */
function laneRoute(inc: string, laneKey: string): BroadcastRoute<'binary'> {
  return { key: ROOM_CLOUDFLARE_PREFIX + routeScope(inc, laneKey), kind: 'binary' }
}

/** The commits of a binary lane or a part's keep their order on the links: only a
 *  non-retained lossy binary one is its lane's `slot`, which can replace an older one; any
 *  other is its `barrier`, which passes none. */
type LaneSlot = { slot?: string; barrier?: string }

function laneSlot(inc: string, lane: LaneId, opts?: CommitOptions): LaneSlot {
  if (lane.kind !== 'binary' && lane.kind !== 'part') return {}
  const key = laneRoute(inc, encodeLaneKey(lane)).key
  if (isLossyCommit(lane, opts)) return { slot: key }
  return { barrier: key }
}

/** Whether a commit to `lane` may replace an older one: a binary lane's lossy commit that
 *  isn't retained. */
function isLossyCommit(lane: LaneId, opts?: CommitOptions): boolean {
  return lane.kind === 'binary' && opts?.lossy === true && opts.retain !== true
}

/** Whether `lane` carries what participants send. A server that missed any other finds what
 *  it says in the store, or asks again. */
function isMessageLane({ kind }: LaneId): boolean {
  return kind !== 'control' && kind !== 'demand'
}

/** A presence route's frame: the relays of one tick, each led by its
 *  byte length (u32, big-endian). */
function encodeRelays(relays: readonly Uint8Array[]): Uint8Array {
  let size = 0
  for (const relay of relays) size += 4 + relay.byteLength
  const frame = new Uint8Array(size)
  const view = new DataView(frame.buffer)
  let at = 0
  for (const relay of relays) {
    view.setUint32(at, relay.byteLength)
    frame.set(relay, at + 4)
    at += 4 + relay.byteLength
  }
  return frame
}

/** The relays an `encodeRelays()` frame holds, each a view of it. */
function* decodeRelays(frame: Uint8Array): Generator<Uint8Array> {
  const view = new DataView(frame.buffer, frame.byteOffset, frame.byteLength)
  let at = 0
  while (at < frame.byteLength) {
    const end = at + 4 + view.getUint32(at)
    yield frame.subarray(at + 4, end)
    at = end
  }
}
