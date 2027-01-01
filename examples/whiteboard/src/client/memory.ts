export { recall, remember }

/** What this browser remembers. It can refuse to, for example in a private window. */
function recall(key: string): string | undefined {
  try {
    return localStorage.getItem(`whiteboard:${key}`) ?? undefined
  } catch {
    return undefined
  }
}

function remember(key: string, value: string): void {
  try {
    localStorage.setItem(`whiteboard:${key}`, value)
  } catch {}
}
