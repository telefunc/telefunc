export { oursOn, asText, OURS }

import type { Rows } from '../../../core/vocabulary.js'
import type { PostgresJs } from './postgresJs.js'

/** A query of ours: it runs as written. */
const OURS = Symbol.for('@telefunc/live/ours')

/** Rows with each value as text: `.raw()` ones hold buffers. */
function asText(rows: unknown[][]): Rows {
  return rows.map((row) => row.map(textOrNull))
}

function textOrNull(value: unknown): string | null {
  if (value === null || typeof value === 'string') return value
  return String(value)
}

/** Runs our queries without the app's row and value transforms. */
function oursOn(sql: Pick<PostgresJs, 'unsafe'>): (text: string, values?: unknown[]) => Promise<Rows> {
  return async (text, values) => {
    const query = sql.unsafe(text, values).raw().transform(false)
    Object.defineProperty(query, OURS, { value: true })
    return asText((await query) as unknown[][])
  }
}
