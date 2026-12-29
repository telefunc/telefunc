export { decodeLaneOrder, decodeBroadcastOrder, laneWhere, historyOf }
export type { LaneRecord, LaneStart, StartRead, Starts }

import type { BroadcastKind } from 'telefunc/__internal'
import { assert } from './assert.js'
import { decodeMessageId, type MessageId } from './messageId.js'
import { orderRecordRefusal } from './redisFailure.js'

/** Where a lane stands: its last commit's place and id, `NO_MESSAGE` before its first. */
type LaneStart = { place: number; id: MessageId }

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

/** A count commands.ts's scripts write: a whole number, a safe integer. Only
 *  its next past 2^53 - 1 is refused. */
function isCount(n: number): boolean {
  return Number.isSafeInteger(n) && n >= 0
}

/** `record` is one the scripts write: an id exactly where a commit was counted. */
function isRecord({ place, id, reliable }: LaneRecord): boolean {
  return isCount(place) && (place === 0) === (id.count === 0) && isCount(reliable) && reliable <= place
}

/** A Room lane's record, as a refusal names it. */
function laneWhere(roomId: string, laneKey: string): string {
  return `lane ${laneKey} of the room '${roomId}'`
}

/** A Room lane's record, `<dc14ddd>` as commands.ts's `ORDER_RECORD_LUA` packs it. */
function decodeLaneOrder(record: Buffer, where: string): LaneRecord {
  if (record.byteLength === 46) {
    const lane = {
      place: record.readDoubleLE(0),
      id: decodeMessageId(record, 8),
      reliable: record.readDoubleLE(22),
    }
    if (isRecord(lane)) return lane
  }
  throw orderRecordRefusal(where)
}

/** Where a Broadcast key's `kind` stands, from its `<dddc14c14dddddd>` record: the kinds share
 *  the seq, and each counts its own places. */
function decodeBroadcastOrder(record: Buffer, kind: BroadcastKind, where: string): LaneRecord {
  if (record.byteLength === 100) {
    const seq = record.readDoubleLE(0)
    const text = {
      place: record.readDoubleLE(8),
      id: decodeMessageId(record, 24),
      reliable: record.readDoubleLE(52),
    }
    const binary = {
      place: record.readDoubleLE(16),
      id: decodeMessageId(record, 38),
      reliable: record.readDoubleLE(60),
    }
    if (isCount(seq) && seq >= text.place + binary.place && isRecord(text) && isRecord(binary)) {
      if (kind === 'text') return text
      return binary
    }
  }
  throw orderRecordRefusal(where)
}
