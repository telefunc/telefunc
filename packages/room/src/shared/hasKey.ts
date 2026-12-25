export { hasKey }

/** Narrows backend and RPC inputs before normalizing their shapes. */
function hasKey<T extends object, Key extends string>(value: T, key: Key): value is Extract<T, Record<Key, unknown>> {
  return Object.hasOwn(value, key)
}
