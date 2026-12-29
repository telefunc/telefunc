// What one visitor, one game and one address may do: this demo is open to everyone.
// How often an address may join is in cloudflare.config.ts.
export { LIMITS, allowPerSecond, allowDrawing, takeSeat }

import type { Mark } from './messages'

const LIMITS = {
  /** People in one game. */
  players: 12,
  /** Pages that play at the same time from one address: a class or an office. */
  seatsPerAddress: 40,
  name: 16,
  guess: 40,
  requestsPerSecond: 5,
  penMovesPerSecond: 60,
  marksPerSecond: 40,
  valuesPerMark: 800,
  valuesPerDrawing: 20_000,
  fillsPerDrawing: 30,
  /** What a game keeps: the last guesses of a turn, and the last drawings for the end. */
  lines: 60,
  pictures: 12,
}

/** Whether one more fits: up to `perSecond`, on average over the last two seconds. */
function allowPerSecond(perSecond: number): () => boolean {
  let used = 0
  let last = Date.now()
  return () => {
    const now = Date.now()
    used = Math.max(0, used - ((now - last) / 1000) * perSecond)
    last = now
    if (used + 1 > perSecond * 2) return false
    used++
    return true
  }
}

/** Whether a page's next mark fits, by its rate and the size of the drawing it adds to. */
function allowDrawing(): (mark: Mark) => boolean {
  const allowMark = allowPerSecond(LIMITS.marksPerSecond)
  let turn = 0
  let values = 0
  let fills = 0
  return (mark) => {
    if (mark.turn !== turn) {
      turn = mark.turn
      values = 0
      fills = 0
    }
    if (!allowMark() || values > LIMITS.valuesPerDrawing) return false
    values += 10
    if (mark.type === 'line') values += mark.points.length
    if (mark.type === 'fill') fills++
    return fills <= LIMITS.fillsPerDrawing
  }
}

const seats = new Map<string, number>()

/** Counts one more page from `address`, unless there are too many. Returns what counts it out again. */
function takeSeat(address: string): (() => void) | null {
  const taken = seats.get(address) ?? 0
  if (taken >= LIMITS.seatsPerAddress) return null
  seats.set(address, taken + 1)
  return () => {
    const left = (seats.get(address) ?? 1) - 1
    if (left > 0) seats.set(address, left)
    else seats.delete(address)
  }
}
