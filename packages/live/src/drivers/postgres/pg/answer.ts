export { answer }

import type { PgCallback, PgResult } from './pg.js'

/** Gives `result` as `pg` does: to `callback`, or as the promise it returns without one. */
function answer(result: Promise<PgResult | PgResult[]>, callback: PgCallback | undefined) {
  if (!callback) return result
  void callBack(result, callback)
  return undefined
}

/** Calls `callback` once, with the error of `result` or its rows: an error `callback` throws isn't passed to it. */
async function callBack(result: Promise<PgResult | PgResult[]>, callback: PgCallback): Promise<void> {
  let rows: PgResult | PgResult[]
  try {
    rows = await result
  } catch (err) {
    callback(err as Error)
    return
  }
  callback(null, rows)
}
