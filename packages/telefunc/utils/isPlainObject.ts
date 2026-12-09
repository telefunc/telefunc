export { isPlainObject }

type PlainObject = Record<string, unknown>

function isPlainObject(value: unknown): value is PlainObject {
  if (typeof value !== 'object' || value === null) {
    return false
  }
  const proto = Object.getPrototypeOf(value)
  // Support `Object.create(null)`
  if (proto === null) {
    return true
  }
  return (
    /* Doesn't work in Cloudlfare Pages workers
    value.constructor === Object
    */
    proto.constructor?.name === 'Object'
  )
}
