// What keeps a public demo usable. How often an address may ask is in `cloudflare.config.ts`.
export { LIMITS, perSecond, oneAtATime }

const LIMITS = {
  people: 8,
  nameLength: 24,
  codeLength: 10_000,
  /** Of a room's document: the code and the last run of every problem, and the traces of deleted text. */
  docBytes: 400_000,
  /** After its last edit. */
  savedHours: 24,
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

/** Returns a function that calls `act` at once, and then once for all the calls that came meanwhile. */
function oneAtATime(act: () => Promise<void>): () => void {
  let isRunning = false
  let isDue = false
  return async () => {
    isDue = true
    if (isRunning) return
    isRunning = true
    while (isDue) {
      isDue = false
      await Promise.all([act(), sleep(100)]).catch(console.error)
    }
    isRunning = false
  }
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms))
}
