export { getLight, smooth, WAVE_SECONDS }
export type { Wave }

import { clamp } from './time'

/** The light of a change on its way from one screen to the other */
type Wave = {
  from: 0 | 1
  /** Where it starts, in CSS pixels */
  x: number
  y: number
  /** Its direction, one of the four */
  dx: number
  dy: number
  /** From one screen to the other */
  length: number
  strength: number
  /** How far to both sides of its tip it is seen */
  reach: number
  seconds: number
}

/** In CSS pixels a second */
const SPEED = 640
const WAVE_SECONDS = 3
/** How far the light's sides stay behind its tip, as in the logo's arrowhead */
const SLOPE = 0.62

/** How much light the waves of a lane bring to an arrow */
function getLight(x: number, y: number, from: 0 | 1, waves: Wave[]) {
  let light = 0
  for (const wave of waves) {
    if (wave.from !== from) continue
    const along = (x - wave.x) * wave.dx + (y - wave.y) * wave.dy
    const inside = smooth(-40, -8, along) * (1 - smooth(wave.length + 8, wave.length + 40, along))
    if (inside === 0) continue
    const side = Math.abs((y - wave.y) * wave.dx - (x - wave.x) * wave.dy)
    const near = Math.exp(-((side / wave.reach) ** 2)) * inside
    light = Math.max(light, getGlow(wave.seconds * SPEED - along - SLOPE * side) * near * wave.strength)
  }
  return light
}

/** The light this far behind the tip. It comes and goes slowly: many in a row are one steady light, and never flicker. */
function getGlow(behind: number) {
  return smooth(0, 110, behind) * Math.exp(-Math.max(0, behind - 110) / 420)
}

function smooth(from: number, to: number, value: number) {
  const k = clamp((value - from) / (to - from))
  return k * k * (3 - 2 * k)
}
