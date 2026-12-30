export { checkIn }
export type { RoomCheck }

import { assertIsNotBrowser } from '../../utils/assertIsNotBrowser.js'
import type { CheckIn, CheckedIn } from '../../backend/contract.js'
import type { RoomStore } from '../../backend/RoomStore.js'
import type { RoomIncarnationId } from '../common/protocol.js'
import { HOLD_CELL_KEYS, LEASE_CELL_PREFIX, META_SEQ_CELL_KEY } from './cells.js'
import { roomMetaSeqOf } from './meta.js'
import { leaseMutation, type LeaseState } from './RoomLease.js'
assertIsNotBrowser()

/** What a server found as it checked in with a room: `kept` says whether its lease was
 *  there, `cells` holds the room's hold counters (`hold.ts`) and what it asked besides, and
 *  `lapsed` names the cells of the leases that did. */
type RoomCheck = Extract<CheckedIn, { kind: 'checked-in' }> & {
  metaSeq: number
}

/** Tells the room that this server is still there, which renews its lease once a write
 *  created it, and asks what it may have missed, the cells `asked` too, in one call. Null
 *  once the room closed. */
async function checkIn(
  store: RoomStore,
  room: RoomIncarnationId,
  { id, created }: LeaseState,
  asked: string[],
): Promise<RoomCheck | null> {
  const request: CheckIn = { keys: [...HOLD_CELL_KEYS, META_SEQ_CELL_KEY, ...asked], lapsing: LEASE_CELL_PREFIX }
  if (created) request.keep = leaseMutation(id)
  const checked = await store.checkIn(room.id, room.inc, request)
  if (checked.kind === 'stale-incarnation') return null
  const metaSeq = roomMetaSeqOf(checked.cells)
  return { ...checked, metaSeq }
}
