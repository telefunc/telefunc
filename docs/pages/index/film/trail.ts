export { createTrail, spark, burst }

import type { Signal } from './field'
import type { Point } from './places'
import type { Person } from './scene'
import { clamp, lerp } from './time'

/** How far a hand moves for each arrowhead */
const STEP = 34
/** As fast as someone usually drags a card, in pixels a second */
const FAST = 420
/** Larger than a screen is high */
const EVERYWHERE = 1000

/** Turns the movement of someone's hand into signals. The faster it moves, the closer and stronger they are. */
function createTrail(from: Person) {
  let last: { at: number; x: number; y: number } | undefined
  return (at: number, x: number, y: number, isDown: boolean): Signal[] => {
    if (last === undefined || at - last.at > 0.5) last = { at, x, y }
    const way = Math.hypot(x - last.x, y - last.y)
    if (way < STEP) return []
    const speed = clamp(way / Math.max(at - last.at, 0.01) / FAST)
    last = { at, x, y }
    const strength = lerp(0.5, 1, speed) * lerp(0.6, 1, Number(isDown))
    return [spark(at, from, { w: 0, x, y }, strength)]
  }
}

/** One arrowhead, at the height of what happened: the stronger, the larger */
function spark(at: number, from: Person, place: Point, strength: number): Signal {
  return { at, from, place, strength, reach: 30 + 75 * strength }
}

/** The logo's three arrowheads, as high as the screens */
function burst(at: number, from: Person, place: Point): Signal[] {
  return [1, 0.7, 0.42].map((strength, i) => ({ at: at + 0.09 * i, from, place, strength, reach: EVERYWHERE }))
}
