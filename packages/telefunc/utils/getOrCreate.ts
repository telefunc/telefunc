export { getOrCreate }

type Store<Key, Value> = { get(key: Key): Value | undefined; set(key: Key, value: Value): unknown }

function getOrCreate<Key, Value>(store: Store<Key, Value>, key: Key, create: () => Value): Value {
  const existing = store.get(key)
  if (existing !== undefined) return existing
  const value = create()
  store.set(key, value)
  return value
}
