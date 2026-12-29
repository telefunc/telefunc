export { closesUnheldAt }

import type { SqlStore } from 'telefunc/__internal'
import { cellSelection } from '../backend/contract.js'
import { decodeCellCounter, publicHead } from '../backend/semantics.js'
import { openConfig } from '../server/lanes/lanes.js'
import { storedHoldRecord } from '../server/lifecycle/hold.js'
import { HOLD_CELL_KEYS, HOLDS_CELL_KEY } from '../server/store/cells.js'
import { readLiveHead, storedCells } from './storage.js'

/** When the open room that nothing holds closes, by authority time; `Infinity`
 *  while one is held, or where it never closes by itself. */
function closesUnheldAt(sql: SqlStore, now: number): number {
  const head = readLiveHead(sql, now)
  if (head?.state !== 'open' || head.currentInc === null) return Infinity
  const { cells } = storedCells(sql, head.currentInc, cellSelection({ keys: HOLD_CELL_KEYS }), now)
  const holds = cells.get(HOLDS_CELL_KEY)
  if (holds === undefined || decodeCellCounter(holds).value > 0) return Infinity
  const hold = openConfig(publicHead(head, head.config))?.hold
  if (!hold) return Infinity
  const { closesIn } = storedHoldRecord(hold, { cells, now })
  if (closesIn === undefined) return Infinity
  return now + closesIn
}
