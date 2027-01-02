export { recall, remember }

type Key = 'board' | 'name'

// A page around this one can keep it from storing anything.

function recall(key: Key): string | null {
  try {
    return localStorage.getItem(key)
  } catch {
    return null
  }
}

function remember(key: Key, value: string): void {
  try {
    localStorage.setItem(key, value)
  } catch {}
}
