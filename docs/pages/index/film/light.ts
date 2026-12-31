export { getLook, getMark, WAVE_SECONDS }
export type { Wave }

import { clamp, lerp } from './time'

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
  /** Whether it has an arrowhead in front, or only glows */
  isHead: boolean
  seconds: number
}
/** `way` is -1 for an arrow that points back to the first screen. */
type Look = { alpha: number; light: number; scale: number; way: 1 | -1 }

const INK = 0.2
/** How bright the glow is that an arrowhead travels in */
const GLOW = 0.34
/** Below this light, an arrow points to the second screen, as all of them do at rest */
const DARK = 0.08
/** In CSS pixels a second */
const SPEED = 620
const WAVE_SECONDS = 2.2
/** How far an arrowhead's arms stay behind its tip, as in the logo */
const SLOPE = 0.62

/** How strong an arrow is in the logo's mark, three arrowheads that get stronger, repeated across the whole stage */
function getMark(x: number, y: number, width: number, height: number) {
  const period = Math.max(width * 0.95, 760)
  const u = (((x + Math.abs(y - height * 0.56) * SLOPE) / period + 0.12) % 1) * 4
  const head = Math.floor(u)
  if (head > 2) return 0
  const part = u - head
  return smooth(0, 0.2, part) * (1 - smooth(0.45, 0.65, part)) * (1 - (2 - head) * 0.34)
}

/** How an arrow looks while the waves pass it */
function getLook(x: number, y: number, mark: number, waves: Wave[]): Look {
  const glow = [0, 0]
  const heads = [0, 0]
  for (const { from, dx, dy, length, reach, strength, isHead, seconds, ...start } of waves) {
    const along = (x - start.x) * dx + (y - start.y) * dy
    const inside = smooth(-40, -8, along) * (1 - smooth(length + 8, length + 40, along))
    if (inside === 0) continue
    const side = Math.abs((y - start.y) * dx - (x - start.x) * dy)
    const near = Math.exp(-((side / reach) ** 2)) * inside * strength
    const behind = seconds * SPEED - along - SLOPE * side
    glow[from] = Math.max(glow[from], getGlow(behind) * near)
    if (isHead) heads[from] = Math.max(heads[from], getHead(behind) * near)
  }
  // Between two people who change something at the same time, an arrow belongs to who is closer.
  const from = Number(glow[1] > glow[0])
  const lead = smooth(0.1, 0.5, Math.abs(glow[0] - glow[1]) / Math.max(glow[from], 0.01))
  const light = lead * Math.max(heads[from], GLOW * glow[from])
  const rest = INK * (0.2 + 1.3 * mark)
  // The arrows of the mark are larger, so it lies in front of the others.
  const look = { light: smooth(0, 0.3, light), scale: 0.84 + 0.36 * mark + 0.3 * light }
  if (from === 0) return { ...look, alpha: lerp(rest, 1, light), way: 1 }
  // It goes dark for a moment, and comes back pointing the other way.
  if (light < DARK) return { ...look, alpha: rest * (1 - light / DARK), way: 1 }
  return { ...look, alpha: (light - DARK) / (1 - DARK), way: -1 }
}

/** The light this far behind the tip: an arrowhead */
function getHead(behind: number) {
  return smooth(0, 22, behind) * (1 - smooth(34, 84, behind))
}

/** The glow this far behind the tip. It comes and goes slowly, so that many in a row are one steady light. */
function getGlow(behind: number) {
  return smooth(0, 110, behind) * Math.exp(-Math.max(0, behind - 110) / 260)
}

function smooth(from: number, to: number, value: number) {
  const k = clamp((value - from) / (to - from))
  return k * k * (3 - 2 * k)
}
