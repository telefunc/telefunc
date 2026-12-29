export { compare, compareOrdered }

/** How `a` sorts against `b`. */
function compare<T extends string | number | bigint>(a: T, b: T): -1 | 0 | 1 {
  if (a === b) return 0
  if (a < b) return -1
  return 1
}

/** `compare()`; `undefined` when either is unknown. */
function compareOrdered<T extends string | number | bigint>(
  a: T | undefined,
  b: T | undefined,
): -1 | 0 | 1 | undefined {
  if (a === undefined || b === undefined) return undefined
  return compare(a, b)
}
