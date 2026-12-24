export { NO_ID, drawCommitId, decodeLaneOrder, decodeBroadcastOrder, laneWhere, historyOf }
export type { LaneStart, StartRead, Starts }

import type { BroadcastKind } from 'telefunc/__internal'
import { assert } from './assert.js'
import { orderRecordRefusal } from './redisFailure.js'

/** Where a lane stands: its last commit's place and id, `NO_ID` before its first. */
type LaneStart = { place: number; id: bigint }

/** What a start script read, with the history it read it from: the node's replication
 *  id, and on a Cluster its config epoch. Another history than a route's last start
 *  can lack what the old one accepted. */
type StartRead<T> = { authority: string; read: T }

/** The history an authority names: its node's replication id, without a Cluster's config epoch. */
function historyOf(authority: string): string {
  const [history] = authority.split(':')
  assert(history !== undefined)
  return history
}

/** Where each lane of a route starts, by its lane key, and the history that says so. */
type Starts = { authority: string; starts: Map<string, LaneStart> }

/** The id of no commit, which a lane's first commit names as before it. */
const NO_ID = BigInt(0)

const ID_BYTES = 8
const POOL_BYTES = 4096
let pool = new Uint8Array(0)
let drawn = 0

/** The id of one publish or commit attempt, which its frame carries and its lane's next
 *  commit names as before it. A pool is never refilled: a command ioredis holds still
 *  points into it. All zero means none, so it is never drawn. */
function drawCommitId(): Uint8Array {
  for (;;) {
    if (drawn === pool.byteLength) {
      pool = crypto.getRandomValues(new Uint8Array(POOL_BYTES))
      drawn = 0
    }
    const id = pool.subarray(drawn, (drawn += ID_BYTES))
    if (new DataView(id.buffer, id.byteOffset, id.byteLength).getBigUint64(0) !== NO_ID) return id
  }
}

/** A count commands.ts's scripts write: a whole number, a safe integer. Only
 *  its next past 2^53 - 1 is refused. */
function isCount(n: number): boolean {
  return Number.isSafeInteger(n) && n >= 0
}

/** `start` is one the scripts write: an id exactly where a commit was counted. */
function isStart({ place, id }: LaneStart): boolean {
  return isCount(place) && (place === 0) === (id === NO_ID)
}

/** A Room lane's record, as a refusal names it. */
function laneWhere(roomId: string, laneKey: string): string {
  return `lane ${laneKey} of the room '${roomId}'`
}

/** A Room lane's record, `<dc8>` as commands.ts's `ORDER_RECORD_LUA` packs it. */
function decodeLaneOrder(record: Uint8Array, where: string): LaneStart {
  if (record.byteLength === 16) {
    const view = new DataView(record.buffer, record.byteOffset, record.byteLength)
    const start = { place: view.getFloat64(0, true), id: view.getBigUint64(8) }
    if (isStart(start)) return start
  }
  throw orderRecordRefusal(where)
}

/** Where a Broadcast key's `kind` stands, from its `<dddc8c8>` record: the kinds share
 *  the seq, and each counts its own places. */
function decodeBroadcastOrder(record: Uint8Array, kind: BroadcastKind, where: string): LaneStart {
  if (record.byteLength === 40) {
    const view = new DataView(record.buffer, record.byteOffset, record.byteLength)
    const seq = view.getFloat64(0, true)
    const text = { place: view.getFloat64(8, true), id: view.getBigUint64(24) }
    const binary = { place: view.getFloat64(16, true), id: view.getBigUint64(32) }
    if (isCount(seq) && seq >= text.place + binary.place && isStart(text) && isStart(binary)) {
      if (kind === 'text') return text
      return binary
    }
  }
  throw orderRecordRefusal(where)
}
