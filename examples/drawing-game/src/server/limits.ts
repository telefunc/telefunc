export { allowPerSecond, allowDrawing, takeSeat }

import { LIMITS } from '../limits'
import type { Mark } from './messages'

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
    if (mark.type === 'fill') {
      if (fills >= LIMITS.fillsPerDrawing) return false
      fills++
    }
    values += 10
    if (mark.type === 'line') values += mark.points.length
    return true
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
