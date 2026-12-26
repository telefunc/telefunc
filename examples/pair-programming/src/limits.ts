// What keeps a public demo usable. How often an address may ask is in `cloudflare.config.ts`.
export { LIMITS, perSecond, bytesPerSecond, everySecond }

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
  /** Of one connection, everything it sends counted. */
  bytesPerSecond: 600_000,
  /** What a message counts as at least, since many small ones cost as much. */
  messageBytes: 1000,
  /** How long a page stays in the room when nothing happens in it, or when nobody can see it. */
  idleMinutes: 5,
  hiddenMinutes: 1,
  runSeconds: 5,
  outputLines: 60,
  lineLength: 300,
}

/** Returns a function that answers `true` at most `max` times a second. */
function perSecond(max: number): () => boolean {
  const mayTake = bytesPerSecond(max)
  return () => mayTake(1)
}

/** Returns a function that answers `true` while what it's given adds up to at most `max` in a second. */
function bytesPerSecond(max: number): (bytes: number) => boolean {
  let second = 0
  let sum = 0
  return (bytes) => {
    const now = Math.floor(Date.now() / 1000)
    if (now !== second) sum = 0
    second = now
    sum += bytes
    return sum <= max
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
