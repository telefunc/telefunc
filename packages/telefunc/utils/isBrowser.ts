export { isBrowser }

function isBrowser(): boolean {
  // A DOM installed on a server can expose a window without making it the global object.
  return globalThis.window === globalThis && typeof globalThis.window.scrollY === 'number'
}
