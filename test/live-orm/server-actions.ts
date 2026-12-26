export { onServerAction, runServerAction }

// What a telefunction leaves for the test to run outside any telefunction. One map for every copy of this module the
// server loaded.
const actions = ((globalThis as Record<symbol, unknown>)[Symbol.for('live-orm:serverActions')] ??= new Map<
  string,
  () => void
>()) as Map<string, () => void>

function onServerAction(key: string, action: () => void) {
  actions.set(key, action)
}

/** Returns false when no telefunction left an action under `key`. */
function runServerAction(key: string): boolean {
  const action = actions.get(key)
  if (!action) return false
  actions.delete(key)
  action()
  return true
}
