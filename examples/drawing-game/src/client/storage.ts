export { gameIdOfPage, newGame, visitorKey }

/** The game in the link, else the one this tab was in, else a new one that nobody else knows. */
function gameIdOfPage(): string {
  const url = new URL(location.href)
  const gameId = url.searchParams.get('game') ?? remember('game', () => randomId())
  url.searchParams.set('game', gameId)
  history.replaceState(null, '', url)
  return gameId
}

/** Tells the server who you are after a reload. Each tab is a player of its own. */
function visitorKey(): string {
  return remember('visitor', () => crypto.randomUUID())
}

function newGame() {
  try {
    sessionStorage.removeItem('game')
  } catch {}
  location.assign('/')
}

function randomId(): string {
  return crypto.randomUUID().replaceAll('-', '').slice(0, 20)
}

const kept = new Map<string, string>()

function remember(key: string, create: () => string): string {
  const value = kept.get(key) ?? read(key) ?? create()
  kept.set(key, value)
  try {
    sessionStorage.setItem(key, value)
  } catch {
    // Blocked, as in a private frame: it lasts until the page is closed.
  }
  return value
}

function read(key: string): string | null {
  try {
    return sessionStorage.getItem(key)
  } catch {
    return null
  }
}
