export { createLogo }
export type { Logo }

import { smooth } from '../time'
import { getBoxes } from './boxes'
import { type Beam, SLOPE } from './light'

/** The logo's three heads on each side of the headline. They light up one after the other, away from the button. */
type Logo = {
  /** Finds its place again, when the page has another size */
  measure(): void
  turn(isOn: boolean): void
  /** Goes on by one frame. Returns whether there is more to come. */
  move(now: number): boolean
  /** The light on an arrow, at its place on the page */
  getBeam(x: number, y: number): Beam
}

const HEADS = [0.36, 0.62, 1]
/** In milliseconds */
const HEAD_DELAY = 90
/** The tip of the first head from the middle, and of each next one from there, as parts of the page's width */
const FIRST = 0.302
const NEXT = 0.073
/** How far its arms stay behind its tip */
const ARMS = 1.15 * SLOPE

function createLogo(page: Element): Logo {
  let middle = { x: 0, y: 0 }
  let height = 0
  const lights = HEADS.map(() => 0)
  let isOn = false
  let since = 0

  return {
    measure() {
      const [{ left, top, right, bottom }] = getBoxes(page, '.hero', (hero) => [hero.getBoundingClientRect()])
      middle = { x: (left + right) / 2, y: (top + bottom) / 2 }
      height = bottom - top
    },
    turn(on) {
      if (on === isOn) return
      isOn = on
      since = performance.now()
    },
    move(now) {
      for (const [i, light] of lights.entries()) {
        const goal = Number(isOn && now - since > HEAD_DELAY * i)
        lights[i] += (goal - light) * 0.16
      }
      return lights.some((light) => Math.abs(light - Number(isOn)) > 0.01)
    },
    getBeam(arrowX, arrowY) {
      const way = Math.sign(arrowX - middle.x) || 1
      const high = Math.abs(arrowY - middle.y)
      const place = Math.abs(arrowX - middle.x) + ARMS * high
      // The arms fade out before they reach the hero's edges.
      const end = 1 - smooth(0.34, 0.94, high / (height / 2))
      let strength = 0
      for (const [i, head] of HEADS.entries()) {
        const behind = (FIRST + NEXT * i) * innerWidth - place
        const inHead = smooth(-14, 6, behind) * (1 - smooth(40, 60, behind))
        strength = Math.max(strength, 0.95 * head * lights[i] * inHead * end)
      }
      return { strength, dx: way, dy: 0 }
    },
  }
}
