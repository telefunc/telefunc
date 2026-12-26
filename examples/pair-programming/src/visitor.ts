export { myRoom, rememberRoom, forgetRoom, savedName, rememberName, inviteLink, copy }

// What this browser remembers of its visitor. A page around this one can keep it from storing anything.

/** The room in the link, else the one this visitor started. */
function myRoom(): string | undefined {
  return new URLSearchParams(location.search).get('room') ?? opened ?? read(() => localStorage, 'room')
}
let opened: string | undefined

function rememberRoom(id: string): void {
  opened = id
  if (!new URLSearchParams(location.search).has('room')) write(() => localStorage, 'room', id)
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

/** Copies the text of `field`, also where a page around this one keeps the clipboard from it. */
async function copy(field: HTMLInputElement): Promise<boolean> {
  try {
    await navigator.clipboard.writeText(field.value)
    return true
  } catch {
    field.select()
    return document.execCommand('copy')
  }
}
