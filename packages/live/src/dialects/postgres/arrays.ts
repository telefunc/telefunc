export { itemsOf, ofArrays, hasAll, hasAny }

import type { ScalarFunction } from '../../core/functions.js'
import { sameValue, type ValueType } from '../../core/types.js'

type Items = (string | null)[]

/** An operator on two arrays of one type; `compute` tells `undefined` when their values don't tell. */
function ofArrays(compute: (a: Items, b: Items, element: ValueType) => boolean | undefined): ScalarFunction {
  return (types, { boolean }) => {
    const [type, other = type] = types.filter((type) => type !== undefined)
    const element = type?.element
    if (!type || !element || type.sqlType !== other?.sqlType) return undefined
    return {
      takes: [type, type],
      returns: boolean,
      of: (a, b) => compute(itemsOf(a), itemsOf(b), element)?.toString(),
    }
  }
}

/** An item as Postgres prints an array: quoted when it holds one of `{},"\`, a space or `NULL`, or nothing. */
const ITEM = /"((?:[^"\\]|\\[^])*)"|([^{},]+)/g

/** `Dialect.itemsOf()`: those of an array of arrays come one after the other, as `ANY` reads them. */
function itemsOf(array: string): Items {
  // Bounds that don't start at 1 come first: `[0:1]={a,b}`.
  const items = array.slice(array.indexOf('{'))
  return [...items.matchAll(ITEM)].map(([, quoted, bare = null]) => {
    if (quoted !== undefined) return quoted.replace(/\\([^])/g, '$1')
    return bare === 'NULL' ? null : bare
  })
}

/** Whether each of `values` is one of `items` (`@>`): a `NULL` is none. */
function hasAll(items: Items, values: Items, type: ValueType): boolean | undefined {
  const found = values.map((value) => has(items, value, type))
  if (found.includes(false)) return false
  return found.includes(undefined) ? undefined : true
}

/** Whether one of `values` is one of `items` (`&&`). */
function hasAny(items: Items, values: Items, type: ValueType): boolean | undefined {
  const found = values.map((value) => has(items, value, type))
  if (found.includes(true)) return true
  return found.includes(undefined) ? undefined : false
}

function has(items: Items, value: string | null, type: ValueType): boolean | undefined {
  const same = items.map((item) => item !== null && value !== null && sameValue(item, value, type))
  if (same.includes(true)) return true
  return same.includes(undefined) ? undefined : false
}
