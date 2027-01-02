export { getOwn }

/** Unlike `object[key]`, it gives nothing that the object inherits: `{}` has no `constructor`. */
function getOwn(object: Record<string, unknown>, key: string): unknown {
  if (Object.hasOwn(object, key)) return object[key]
  return undefined
}
