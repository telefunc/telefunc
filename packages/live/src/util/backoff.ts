export { backoff }

import { unrefTimer } from 'telefunc/__internal'

const FIRST_MS = 100
const LAST_MS = 10_000

/** The pause before trying again after `failures` failures in a row, one at least: it doubles on each. */
function backoff(failures: number): Promise<void> {
  const ms = Math.min(FIRST_MS * 2 ** (failures - 1), LAST_MS)
  return new Promise((resolve) => unrefTimer(setTimeout(resolve, ms)))
}
