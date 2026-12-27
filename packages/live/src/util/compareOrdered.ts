export { compare, compareOrdered }

/** How `a` sorts against `b`. */
function compare<T extends string | number | bigint>(a: T, b: T): -1 | 0 | 1 {
  if (a === b) return 0
  return a < b ? -1 : 1
}

/** `compare()`; `undefined` when either is unknown. */
function compareOrdered<T extends string | number | bigint>(
  a: T | undefined,
  b: T | undefined,
): -1 | 0 | 1 | undefined {
  return a === undefined || b === undefined ? undefined : compare(a, b)
}
