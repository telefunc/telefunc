// What keeps a public demo usable. How often an address may ask is in `cloudflare.config.ts`.
export { LIMITS, perSecond, everySecond }

const LIMITS = {
  people: 8,
  nameLength: 24,
  codeLength: 10_000,
  /** Of a room's document: the code and the last run of every problem, and the traces of deleted text. */
  docBytes: 400_000,
  /** After its last edit. */
  savedDays: 7,
  /** Of one page: what it writes, its caret, the output of its runs, and its presses on Run and the like. */
  editsPerSecond: 60,
  presencePerSecond: 60,
  reportsPerSecond: 20,
  actionsPerSecond: 10,
  /** How long a page stays in the room when nothing happens in it, or when nobody can see it. */
  idleMinutes: 5,
  hiddenMinutes: 1,
  runSeconds: 5,
  outputLines: 60,
  lineLength: 300,
}

/** Returns a function that answers `true` at most `max` times a second. */
function perSecond(max: number): () => boolean {
  let second = 0
  let count = 0
  return () => {
    const now = Math.floor(Date.now() / 1000)
    if (now !== second) count = 0
    second = now
    count++
    return count <= max
  }
}

/** Returns a function that calls `act` a second later, once for all the calls until then. */
function everySecond(act: () => Promise<void>): () => void {
  let isDue = false
  return () => {
    if (isDue) return
    isDue = true
    setTimeout(() => {
      isDue = false
      void act()
    }, 1000)
  }
}
