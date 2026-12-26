export { hiddenNames, takeHiddenFields, takeHiddenValues, keepHiddenValues }

import { HIDDEN_PREFIX, PRECISION_BUDGET } from '../core/vocabulary.js'
import type { AppStatement } from '../engine/liveDatabase.js'

/** The names of the statement's hidden columns, in order. */
function hiddenNames(statement: AppStatement): string[] {
  return Array.from({ length: statement.hiddenColumns }, (_, i) => `${HIDDEN_PREFIX}${i}`)
}

/** Removes the statement's hidden columns (the last ones) from `fields`, returning their names. */
function takeHiddenFields(fields: { name: string }[], statement: AppStatement): string[] {
  const hidden = fields.splice(fields.length - statement.hiddenColumns, statement.hiddenColumns).map((f) => f.name)
  if (!statement.returnsRows) fields.length = 0
  return hidden
}

/** Removes the hidden columns from each row (in place), returning their values. */
function takeHiddenValues(rows: unknown[], hidden: string[], arrayRows: boolean): (string | null)[][] {
  if (hidden.length === 0) return []
  return rows.map((row) => takeHidden(row, hidden, arrayRows))
}

/** `takeHiddenValues()` for rows read a batch at a time, their values added to `kept`, which holds those of at most
 *  `PRECISION_BUDGET` rows: past it, `undefined`, as many as the matcher doesn't keep. */
function keepHiddenValues(
  rows: unknown[],
  hidden: string[],
  arrayRows: boolean,
  kept: (string | null)[][] | undefined,
): (string | null)[][] | undefined {
  if (hidden.length === 0) return kept
  for (const row of rows) {
    const values = takeHidden(row, hidden, arrayRows)
    if (kept && kept.length < PRECISION_BUDGET) kept.push(values)
    else kept = undefined
  }
  return kept
}

function takeHidden(row: unknown, hidden: string[], arrayRows: boolean): (string | null)[] {
  if (arrayRows) return (row as (string | null)[]).splice(-hidden.length, hidden.length)
  const record = row as Record<string, string | null>
  const values = hidden.map((name) => record[name] ?? null)
  for (const name of hidden) delete record[name]
  return values
}
