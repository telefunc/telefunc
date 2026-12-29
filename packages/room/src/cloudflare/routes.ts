export { isLossyCommit, laneRoute, laneSlot, routeLease, routeScope, incarnationScopes, encodeRelays, decodeRelays }
export type { RouteInstallation }

import type { BroadcastRoute } from 'telefunc/__internal'
import { ROOM_CLOUDFLARE_PREFIX } from '../server/common/constants.js'
import { encodeLaneKey } from '../backend/laneKey.js'
import type { CommitOptions, LaneId } from '../backend/contract.js'

// A session's subscription to a lane is its lease on the lane's scope at the room's
// authority (core's `leases.ts`), held by its session DO. Scopes are an incarnation's, so
// a recreated room fences off surviving old subscriptions.

type RouteInstallation = {
  roomId: string
  inc: string
  laneKey: string
  sessionDoId: string
  leaseId: string
  /** The bucket its session DO was placed in, where Broadcast delivers the lane's frames. */
  bucket: string
}

function routeScope(inc: string, laneKey: string): string {
  return JSON.stringify([inc, laneKey])
}

/** What every scope of `inc` starts with. */
function incarnationScopes(inc: string): string {
  return JSON.stringify([inc, '']).slice(0, -'""]'.length)
}

function routeLease({ inc, laneKey, sessionDoId, leaseId, bucket }: RouteInstallation) {
  return { scope: routeScope(inc, laneKey), holder: sessionDoId, lease: leaseId, bucket }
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
