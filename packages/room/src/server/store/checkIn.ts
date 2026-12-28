export { checkIn }
export type { RoomCheck }

import { assertIsNotBrowser } from '../../utils/assertIsNotBrowser.js'
import type { CheckIn, CheckedIn } from '../../backend/contract.js'
import type { RoomStore } from '../../backend/RoomStore.js'
import type { HostRecord } from '../../shared/protocol.js'
import type { RoomIncarnationId } from '../common/protocol.js'
import {
  HOLD_CELL_KEYS,
  HOST_CELL_KEY,
  LEASE_CELL_PREFIX,
  META_DROP_PENDING_CELL_KEY,
  META_SEQ_CELL_KEY,
} from './cells.js'
import { hostRecordIn } from './host.js'
import { roomMetaSeqOf } from './meta.js'
import { leaseMutation, type RoomLease } from './RoomLease.js'
assertIsNotBrowser()

/** What a server found as it checked in with a room: `cells` holds the room's hold
 *  counters (`hold.ts`), and `lapsed` names the cells of the leases that did. */
type RoomCheck = Pick<
  Extract<CheckedIn, { kind: 'checked-in' }>,
  'head' | 'cells' | 'lapsed' | 'controlSeq' | 'now'
> & {
  /** What this server hosted under its lease is no longer its own. */
  leaseLost: boolean
  metaSeq: number
  /** A replace left a generation of the room's meta to drop. */
  metaDropPending: boolean
  /** Who runs the room's host, as far as it was asked. */
  host: HostRecord | null
}

/** Tells the room that this server is still there, which renews its lease once a write
 *  created it, and asks what it may have missed, with `asksHost` who runs the room's host
 *  too, in one call. Null once the room closed. */
async function checkIn(
  store: RoomStore,
  room: RoomIncarnationId,
  lease: RoomLease,
  asksHost: boolean,
): Promise<RoomCheck | null> {
  const { id, created } = lease
  const request: CheckIn = {
    keys: [...HOLD_CELL_KEYS, META_SEQ_CELL_KEY, META_DROP_PENDING_CELL_KEY],
    lapsing: LEASE_CELL_PREFIX,
  }
  if (created) request.keep = leaseMutation(id)
  if (asksHost) request.keys.push(HOST_CELL_KEY)
  const checked = await store.checkIn(room.id, room.inc, request)
  if (checked.kind === 'stale-incarnation') return null
  const leaseLost = created && !checked.kept
  if (leaseLost) lease.lost(id)
  const { head, cells, lapsed, controlSeq, now } = checked
  return {
    head,
    cells,
    lapsed,
    controlSeq,
    now,
    leaseLost,
    metaSeq: roomMetaSeqOf(cells),
    metaDropPending: cells.has(META_DROP_PENDING_CELL_KEY),
    host: hostRecordIn(cells.get(HOST_CELL_KEY)),
  }
}
