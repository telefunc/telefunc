export { STORE_DM_REPLY, storeDmReply, readDmReply, takeDmReplies, dropDmReply }
export type { DmReplyKey }

import type { RoomStore } from '../../backend/RoomStore.js'
import type { RoomOperation } from '../../backend/contract.js'
import { Slice } from '../../shared/Slice.js'
import { roomClosedError } from '../../shared/errors.js'
import type { RoomResult } from '../../shared/protocol.js'
import { deleteCells, readOpenCells } from './cellStore.js'
import { runOperation } from './operations.js'
import type { RoomIncarnationId } from '../common/protocol.js'
import { dmReplyOf } from '../lanes/lanes.js'
import { dmReplyCellKey, dmReplyCellPrefix, holdsClaims, lastIdOfCellKey, memberCellKey } from './cells.js'

// A DM's reply, stored for its sender to take until the sender leaves: the `dm-ack`
// frame's own bytes, which read as the reply they carry.

/** A stored reply's key: the DM's sender, and its `ackId`. */
type DmReplyKey = { sender: string; ackId: string }

type StoreDmReplyArgs = DmReplyKey & {
  reply: Uint8Array
  /** The claims the reply requires (`RoomWrites.claims`). */
  claims: string[]
}

/** Kept only while its sender is a member, whose leave drops what it never settled. */
const STORE_DM_REPLY: RoomOperation<'storeDmReply', StoreDmReplyArgs, void> = {
  name: 'storeDmReply',
  plan(tx, { sender, ackId, reply, claims }) {
    if (tx.cell(memberCellKey(sender)) === undefined || !holdsClaims(tx, claims)) return
    tx.write({ key: dmReplyCellKey(sender, ackId), bytes: reply })
  },
}

async function storeDmReply(store: RoomStore, room: RoomIncarnationId, reply: StoreDmReplyArgs): Promise<void> {
  await runOperation(store, room, STORE_DM_REPLY, reply)
}

/** The reply stored for `ackId`, or null if none is. */
async function readDmReply(
  store: RoomStore,
  room: RoomIncarnationId,
  { sender, ackId }: DmReplyKey,
): Promise<RoomResult | null> {
  const key = dmReplyCellKey(sender, ackId)
  const raw = (await readOpenCells(store, room, [key])).cells.get(key)
  if (raw === undefined) return null
  return dmReplyOf(raw)
}

/** Every reply stored for `sender`, with its `ackId`; each page is deleted
 *  once its replies were taken. */
async function* takeDmReplies(
  store: RoomStore,
  room: RoomIncarnationId,
  sender: string,
): AsyncGenerator<[ackId: string, reply: RoomResult], void> {
  const slice = new Slice()
  for await (const page of store.reads.readCellPages(room.id, room.inc, dmReplyCellPrefix(sender))) {
    if (page.kind === 'stale-incarnation') throw roomClosedError(room.id)
    for (const [key, raw] of page.cells) yield [lastIdOfCellKey(key), dmReplyOf(raw)]
    if (!(await deleteCells(store, room, page.cells.keys()))) throw roomClosedError(room.id)
    if (slice.over) await slice.next()
  }
}

async function dropDmReply(store: RoomStore, room: RoomIncarnationId, { sender, ackId }: DmReplyKey): Promise<void> {
  if (!(await deleteCells(store, room, [dmReplyCellKey(sender, ackId)]))) {
    throw roomClosedError(room.id)
  }
}
