export { hasKey }

/** Narrows Room unions whose variants carry different own keys. */
function hasKey<T extends object, Key extends string>(value: T, key: Key): value is Extract<T, Record<Key, unknown>> {
  return Object.hasOwn(value, key)
}
