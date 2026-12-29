export { SyncCall, valuesOf }
export type { RowsKind, SyncStatement }

import type { Rows } from '../../../core/vocabulary.js'
import { paramValues } from '../../../dialects/sqlite/tokens.js'
import type { LiveDatabase } from '../../../engine/liveDatabase.js'
import type { AppStatement } from '../../../engine/statement.js'
import { assert } from '../../../util/assert.js'
import { hiddenNames, keepHiddenValues, takeHiddenValues } from '../../hiddenColumns.js'

/** A statement the app prepared. */
type SyncStatement = {
  readonly text: string
  /** Prepares `text` (ours) in the modes the app's statement is in. */
  readonly prepare: (text: string) => object
}

/** How a method returns rows: as objects, as arrays, or in a form whose last columns can't be taken (one value per
 *  row, nested by table, as bytes, or as they're read). */
type RowsKind = 'objects' | 'arrays' | 'other'

/** One call of a statement of the app's, with `params`, through a method that returns rows as `rows`. */
class SyncCall {
  readonly planned: AppStatement
  /** The hidden columns' values of the rows read one at a time (`keepHiddenValues()`). */
  keptRows: Rows | undefined = []
  private readonly statement: SyncStatement
  private readonly values: unknown[] | undefined
  private readonly hidden: string[]
  private readonly arrayRows: boolean

  constructor(live: LiveDatabase, db: object, statement: SyncStatement, params: unknown[], rows: RowsKind) {
    this.statement = statement
    this.values = valuesOf(statement.text, params)
    const rewrite = this.values !== undefined && rows !== 'other'
    this.planned = live.statementFor(db, statement.text, this.values ?? [], { rewrite })
    this.hidden = hiddenNames(this.planned)
    this.arrayRows = rows === 'arrays'
  }

  /** Sends what was planned: the app's statement through `native`, or ours through its method `name`. */
  send(name: string, native: () => unknown): unknown {
    if (this.planned.text === this.statement.text) return native()
    const values = this.planned.values ?? this.values
    assert(values)
    return callMethod(this.statement.prepare(this.planned.text), name, values)
  }

  /** Takes the hidden columns off the rows the method `name` returned. */
  takeHidden(name: string, result: unknown): Rows {
    // `get()` returns one row, which may be an array itself.
    if (name !== 'get' && Array.isArray(result)) return takeHiddenValues(result, this.hidden, this.arrayRows)
    if (result === undefined || result === null) return []
    return takeHiddenValues([result], this.hidden, this.arrayRows)
  }

  /** Takes the hidden columns off `row`, one of the rows read one at a time. */
  keepHidden(row: unknown): void {
    this.keptRows = keepHiddenValues([row], this.hidden, this.arrayRows, this.keptRows)
  }
}

/** Calls the method `name` of `prepared`, a statement of the driver's. */
function callMethod(prepared: object, name: string, args: unknown[]): unknown {
  const method: unknown = Reflect.get(prepared, name)
  assert(typeof method === 'function')
  return Reflect.apply(method, prepared, args)
}

/** The values of `text`'s parameters by number, from the app's arguments: an array among them is spread, an object
 *  holds the named ones (`paramValues()`). */
function valuesOf(text: string, params: unknown[]): unknown[] | undefined {
  const anonymous: unknown[] = []
  let named: Record<string, unknown> | undefined
  for (const param of params) {
    if (Array.isArray(param)) anonymous.push(...param)
    else if (param !== null && typeof param === 'object' && Object.getPrototypeOf(param) === Object.prototype)
      named = param as Record<string, unknown>
    else anonymous.push(param)
  }
  if (!named) return anonymous
  return paramValues(text, anonymous, named)
}
