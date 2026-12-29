export { sendWrite }

import type { Rows } from '../../../core/vocabulary.js'
import type { AppStatement } from '../../../engine/statement.js'
import { hiddenNames, keepHiddenValues } from '../../hiddenColumns.js'
import type { PgClient, PgQueryClass, PgQueryConfig, PgResult } from './pg.js'

/** Sends a write whose rows are all ours through `send`, taking each as it comes: `pg` holds every row of a result. Gives
 *  its result without rows, and their values up to `PRECISION_BUDGET` rows (`keepHiddenValues()`). */
function sendWrite(
  statement: AppStatement,
  config: PgQueryConfig,
  Query: PgQueryClass,
  send: PgClient['query'],
): Promise<{ result: PgResult; written: Rows | undefined }> {
  const names = hiddenNames(statement)
  let written: Rows | undefined = []
  return new Promise((resolve, reject) => {
    const query = new Query(config, (err, result) => {
      if (err) reject(err)
      else resolve({ result, written })
    })
    query.on('row', (row, result) => {
      written = keepHiddenValues([row], names, Array.isArray(row), written)
      // `pg` adds this one once the event ends.
      result.rows.length = 0
    })
    // A client reads its timeout from what it is given.
    send(Object.assign(query, { query_timeout: config.query_timeout }))
  })
}
