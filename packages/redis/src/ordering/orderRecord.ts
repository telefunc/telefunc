export { decodeCommit, decodeLaneOrder, decodeBroadcastOrder, laneWhere, historyOf, NO_START }
export type { Commit, LaneRecord, LaneStart, StartRead, Starts }

import type { BroadcastKind } from 'telefunc/__internal'
import { assert } from '../assert.js'
import { decodeMessageId, NO_MESSAGE, type MessageId } from './messageId.js'
import { WORD, ID_BYTES, LANE, BROADCAST } from './orderLayout.js'
import { orderRecordRefusal } from '../connection/redisFailure.js'

/** Where a lane stands: its last commit's place and id, `NO_MESSAGE` before its first. */
type LaneStart = { place: number; id: MessageId }

/** A commit's place on its lane, and when Redis made it. */
type Commit = { place: number; timestamp: number }

const NO_COMMIT: Commit = { place: 0, timestamp: 0 }

/** A lane's order record: where it stands, and `reliable`, its last commit that a server which
 *  missed it reads later, `NO_COMMIT` before its first. */
type LaneRecord = LaneStart & { reliable: Commit }

const NO_START: LaneRecord = { place: 0, id: NO_MESSAGE, reliable: NO_COMMIT }

/** What a start script read, with the history it read it from: the node's replication
 *  id, and on a Cluster its config epoch. Another history than a route's last start
 *  can lack what the old one accepted. `ended`: its Room's incarnation did. */
type StartRead<T> = { authority: string; ended: boolean; read: T }

/** The history an authority names: its node's replication id, without a Cluster's config epoch. */
function historyOf(authority: string): string {
  const [history] = authority.split(':')
  assert(history !== undefined)
  return history
}

/** Where each lane of a route starts, by its lane key, and the history that says so.
 *  `ended`: its Room's incarnation did, so nothing follows. */
type Starts = { authority: string; ended: boolean; starts: Map<string, LaneRecord> }

/** A count commands.ts's scripts write: a whole number, a safe integer. Only
 *  its next past 2^53 - 1 is refused. */
function isCount(n: number): boolean {
  return Number.isSafeInteger(n) && n >= 0
}

/** `record` is one the scripts write: an id exactly where a commit was counted. */
function isRecord({ place, id, reliable }: LaneRecord): boolean {
  return isCount(place) && (place === 0) === (id.count === 0) && isCount(reliable.place) && reliable.place <= place
}

/** A commit as commands.ts's `commitLua` packs it, `<dd`. */
function decodeCommit(bytes: Buffer, at: number): Commit {
  return { place: bytes.readDoubleLE(at), timestamp: bytes.readDoubleLE(at + WORD) }
}

/** A Room lane's record, as a refusal names it. */
function laneWhere(roomId: string, laneKey: string): string {
  return `lane ${laneKey} of the room '${roomId}'`
}

/** A Room lane's record. */
function decodeLaneOrder(record: Buffer, where: string): LaneRecord {
  if (record.byteLength === LANE.bytes) {
    const lane = {
      place: record.readDoubleLE(0),
      id: decodeMessageId(record, WORD),
      reliable: decodeCommit(record, WORD + ID_BYTES),
    }
    if (isRecord(lane)) return lane
  }
  throw orderRecordRefusal(where)
}

/** Where a Broadcast key's `kind` stands, from its record: the kinds share
 *  the seq, and each counts its own places. */
function decodeBroadcastOrder(record: Buffer, kind: BroadcastKind, where: string): LaneRecord {
  if (record.byteLength === BROADCAST.bytes) {
    const seq = record.readDoubleLE(0)
    const text = {
      place: record.readDoubleLE(WORD),
      id: decodeMessageId(record, BROADCAST.textId),
      reliable: decodeCommit(record, BROADCAST.textCommit),
    }
    const binary = {
      place: record.readDoubleLE(2 * WORD),
      id: decodeMessageId(record, BROADCAST.binaryId),
      reliable: decodeCommit(record, BROADCAST.binaryCommit),
    }
    if (isCount(seq) && seq >= text.place + binary.place && isRecord(text) && isRecord(binary)) {
      if (kind === 'text') return text
      return binary
    }
  }
  throw orderRecordRefusal(where)
}
