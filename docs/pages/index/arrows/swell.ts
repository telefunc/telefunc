export { createSwell }
export type { Swell }

import { clamp, smooth } from '../time'
import { type Beam, SLOPE } from './light'

/** The logo's three arrowheads run through the arrows behind the headline, to both sides */
type Swell = {
  isOver(now: number): boolean
  /** The light on an arrow */
  getBeam(x: number, y: number, now: number): Beam
}

const SECONDS = 1.9
const HEADS = [1, 0.65, 0.35]
const HEAD_GAP = 140
/** How far the first arrowhead goes on beyond the light, until the last one is gone too */
const BEYOND = 740

/** It starts at the middle of the hero's lower edge, where the picture hides it. */
function createSwell(hero: Element): Swell {
  const start = performance.now()
  const { left, width, bottom, height } = hero.getBoundingClientRect()
  const [x, y] = [left + width / 2, bottom]
  const reach = Math.max(innerWidth / 2, 400)
  const getAge = (now: number) => (now - start) / SECONDS / 1000
  // It answers at once, and slows down on its way.
  const getTip = (now: number) => Math.sin((clamp(getAge(now)) * Math.PI) / 2) * (reach + BEYOND)

  return {
    isOver: (now) => getAge(now) > 1,
    getBeam(arrowX, arrowY, now) {
      const [dx, dy] = [arrowX - x, arrowY - y]
      const behind = getTip(now) - Math.abs(dx) - SLOPE * Math.abs(dy)
      let strength = 0
      for (const [i, head] of HEADS.entries()) {
        const inHead = behind - HEAD_GAP * i
        strength = Math.max(strength, head * smooth(0, 24, inHead) * (1 - smooth(40, 100, inHead)))
      }
      // The arrows to its left point left while they are lit.
      let way = 1
      if (dx < 0) way = -1
      return { strength: strength * (1 - smooth(0.3, 1, Math.hypot(dx / reach, dy / height))), dx: way, dy: 0 }
    },
  }
}
