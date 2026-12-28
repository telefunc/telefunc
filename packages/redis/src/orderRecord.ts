export { NO_ID, drawCommitId, decodeLaneOrder, decodeBroadcastOrder, laneWhere, historyOf }
export type { LaneRecord, LaneStart, StartRead, Starts }

import type { BroadcastKind } from 'telefunc/__internal'
import { assert } from './assert.js'
import { orderRecordRefusal } from './redisFailure.js'

/** Where a lane stands: its last commit's place and id, `NO_ID` before its first. */
type LaneStart = { place: number; id: bigint }

/** A lane's order record: where it stands, and `reliable`, the place of its last commit that a
 *  server which missed it reads later, 0 before its first. */
type LaneRecord = LaneStart & { reliable: number }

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
type Starts = { authority: string; starts: Map<string, LaneRecord> }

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

/** `record` is one the scripts write: an id exactly where a commit was counted. */
function isRecord({ place, id, reliable }: LaneRecord): boolean {
  return isCount(place) && (place === 0) === (id === NO_ID) && isCount(reliable) && reliable <= place
}

/** A Room lane's record, as a refusal names it. */
function laneWhere(roomId: string, laneKey: string): string {
  return `lane ${laneKey} of the room '${roomId}'`
}

/** A Room lane's record, `<dc8d>` as commands.ts's `ORDER_RECORD_LUA` packs it. */
function decodeLaneOrder(record: Uint8Array, where: string): LaneRecord {
  if (record.byteLength === 24) {
    const view = new DataView(record.buffer, record.byteOffset, record.byteLength)
    const lane = { place: view.getFloat64(0, true), id: view.getBigUint64(8), reliable: view.getFloat64(16, true) }
    if (isRecord(lane)) return lane
  }
  throw orderRecordRefusal(where)
}

/** Where a Broadcast key's `kind` stands, from its `<dddc8c8>` record: the kinds share
 *  the seq, and each counts its own places. */
function decodeBroadcastOrder(record: Uint8Array, kind: BroadcastKind, where: string): LaneRecord {
  if (record.byteLength === 40) {
    const view = new DataView(record.buffer, record.byteOffset, record.byteLength)
    const seq = view.getFloat64(0, true)
    const textPlace = view.getFloat64(8, true)
    const binaryPlace = view.getFloat64(16, true)
    const text = { place: textPlace, id: view.getBigUint64(24), reliable: textPlace }
    const binary = { place: binaryPlace, id: view.getBigUint64(32), reliable: binaryPlace }
    if (isCount(seq) && seq >= text.place + binary.place && isRecord(text) && isRecord(binary)) {
      if (kind === 'text') return text
      return binary
    }
  }
  throw orderRecordRefusal(where)
}
