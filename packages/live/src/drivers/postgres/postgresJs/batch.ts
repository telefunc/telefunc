export { batchOf }
export type { Batch }

import type { LiveDatabase } from '../../../engine/liveDatabase.js'
import type { PostgresJs, Query } from './postgresJs.js'
import { textOf, type Known } from './query.js'

type Batch = { part: Query; known: Known }[]

/** The queries of a `sql.batch()` when each only reads or writes rows, so that all can be planned before it is sent. */
function batchOf({ parts }: Query, sql: PostgresJs, live: LiveDatabase): Batch | undefined {
  if (!parts) return undefined
  const batch: Batch = []
  for (const part of parts) {
    const known = textOf(part, sql)
    if (!known || !live.split(known.text, 'independent')) return undefined
    batch.push({ part, known })
  }
  return batch
}
