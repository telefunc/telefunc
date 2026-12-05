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
    // Read on the prototype: the object's own `constructor` property, e.g. a telefunction's, doesn't hide it
    proto.constructor?.name === 'Object'
  )
}
