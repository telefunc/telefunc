export { closesUnheldAt }

import type { SqlStore } from 'telefunc/__internal'
import { cellSelection } from '../backend/contract.js'
import { decodeCellCounter, publicHead } from '../backend/semantics.js'
import { openConfig } from '../server/lanes/lanes.js'
import { storedHoldRecord } from '../server/lifecycle/hold.js'
import { HOLD_CELL_KEYS, HOLDS_CELL_KEY } from '../server/store/cells.js'
import { readLiveHead, storedCells } from './storage.js'

/** When the open room that nothing holds closes, by authority time; null while one is held,
 *  or where it never closes by itself. */
function closesUnheldAt(sql: SqlStore, now: number): number | null {
  const head = readLiveHead(sql, now)
  if (head?.state !== 'open' || head.currentInc === null) return null
  const { cells } = storedCells(sql, head.currentInc, cellSelection({ keys: HOLD_CELL_KEYS }), now)
  const holds = cells.get(HOLDS_CELL_KEY)
  if (holds === undefined || decodeCellCounter(holds).value > 0) return null
  const hold = openConfig(publicHead(head, head.config))?.hold
  if (!hold) return null
  const { closesIn } = storedHoldRecord(hold, { cells, now })
  if (closesIn === undefined) return null
  return now + closesIn
}
