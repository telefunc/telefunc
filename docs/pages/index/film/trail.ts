export { createTrail, spark, burst, space }

import type { Signal } from '../arrows/picture'
import type { Point } from './places'
import type { Person } from './scene'
import { clamp, lerp } from './time'

/** How far a hand moves for each signal */
const STEP = 34
/** As fast as someone usually drags a card, in pixels a second */
const FAST = 420
/** Larger than a screen is high */
const EVERYWHERE = 1000
/** At most three flashes a second are safe to look at: https://www.w3.org/WAI/WCAG22/Understanding/three-flashes-or-below-threshold */
const HEADWAY = 0.42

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

/** At the height of what happened: the stronger, the larger */
function spark(at: number, from: Person, place: Point, strength: number): Signal {
  return { at, from, place, strength, reach: 34 + 80 * strength, isHead: false }
}

/** As high as the screens */
function burst(at: number, from: Person, place: Point): Signal {
  return { at, from, place, strength: 1, reach: EVERYWHERE, isHead: true }
}

/** Gives an arrowhead to the first signal and to those that come long enough after the one before */
function space() {
  const heads = [-Infinity, -Infinity]
  return (signal: Signal): Signal => {
    const isHead = signal.isHead || signal.at - heads[signal.from] >= HEADWAY
    if (isHead) heads[signal.from] = signal.at
    return { ...signal, isHead }
  }
}
