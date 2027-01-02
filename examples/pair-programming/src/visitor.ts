export { myRoom, rememberRoom, forgetRoom, savedName, rememberName, inviteLink }

// What this browser remembers of its visitor. A page around this one can keep it from storing anything.

/** The room in the link, else the one this visitor started. */
function myRoom(): string | undefined {
  return new URLSearchParams(location.search).get('room') ?? read(() => localStorage, 'room')
}

function rememberRoom(id: string): void {
  const url = new URL(location.href)
  if (url.searchParams.has('room')) return
  write(() => localStorage, 'room', id)
  url.searchParams.set('room', id)
  history.replaceState(history.state, '', url)
}

function forgetRoom(): void {
  write(() => localStorage, 'room', '')
}

/** The name this tab had before a reload. */
function savedName(): string | undefined {
  return read(() => sessionStorage, 'name')
}

function rememberName(name: string): void {
  write(() => sessionStorage, 'name', name)
}

function read(storage: () => Storage, key: string): string | undefined {
  try {
    return storage().getItem(key) || undefined
  } catch {
    return undefined
  }
}

function write(storage: () => Storage, key: string, value: string): void {
  try {
    storage().setItem(key, value)
  } catch {}
}

function inviteLink(roomId: string): string {
  return `${location.origin}/?room=${roomId}`
}
