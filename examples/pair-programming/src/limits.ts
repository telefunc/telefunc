// What keeps a public demo usable. How often an address may ask is in `cloudflare.config.ts`.
export { LIMITS, perSecond, spaceIn, sleep }

import * as Y from 'yjs'

const LIMITS = {
  people: 8,
  nameLength: 24,
  codeLength: 10_000,
  /** Of a room's code: that of every problem, and the traces of deleted text. */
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

/** Returns a function that answers whether `doc` has space for another edit. */
function spaceIn(doc: Y.Doc): () => boolean {
  let bytes = sizeOf(doc)
  doc.on('update', (update) => (bytes += update.length))
  return () => {
    // What was deleted counts until it's measured again
    if (bytes > LIMITS.docBytes) bytes = sizeOf(doc)
    return bytes <= LIMITS.docBytes
  }
}

function sizeOf(doc: Y.Doc): number {
  return Y.encodeStateAsUpdate(doc).length
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms))
}
