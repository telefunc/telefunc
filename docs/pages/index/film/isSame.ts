export { isSame }

/** Whether two moments of the film show the same. Every moment is a new object. */
function isSame<Moment extends object>(before: Moment, after: Moment): boolean {
  if (before === after) return true
  const names = Object.keys(after) as (keyof Moment)[]
  if (names.length !== Object.keys(before).length) return false
  return names.every((name) => {
    const [a, b] = [before[name], after[name]]
    if (isObject(a) && isObject(b)) return isSame(a, b)
    return a === b
  })
}

function isObject(value: unknown): value is object {
  return typeof value === 'object' && value !== null
}
