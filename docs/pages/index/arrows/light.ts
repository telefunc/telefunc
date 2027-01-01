export { getBeam, getLook, SLOPE, WAVE_SECONDS }
export type { Beam, Wave }

import { lerp, smooth } from '../film/time'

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
/** Light that has a direction */
type Beam = { strength: number; dx: number; dy: number }
type Look = { alpha: number; color: number; scale: number; dx: number; dy: number }

/** How bright the glow is that an arrowhead travels in */
const GLOW = 0.34
/** Below this light, an arrow points to the right, as all of them do at rest */
const DARK = 0.08
/** In CSS pixels a second */
const SPEED = 620
const WAVE_SECONDS = 2.2
/** How far an arrowhead's arms stay behind its tip, as in the logo */
const SLOPE = 0.62

/** The light of all the waves that pass an arrow */
function getBeam(x: number, y: number, waves: Wave[]): Beam {
  const glow = [0, 0]
  const heads = [0, 0]
  const ways = [
    { dx: 1, dy: 0 },
    { dx: 1, dy: 0 },
  ]
  for (const wave of waves) {
    const { from, dx, dy, length, reach, strength, isHead, seconds } = wave
    ways[from] = wave
    const [right, down] = [x - wave.x, y - wave.y]
    const along = right * dx + down * dy
    const side = Math.abs(down * dx - right * dy)
    const behind = seconds * SPEED - along - SLOPE * side
    // It isn't here yet, or too far away to be seen.
    if (behind < 0 || side > 2.7 * reach) continue
    const inside = smooth(-40, -8, along) * (1 - smooth(length + 8, length + 40, along))
    const near = Math.exp(-((side / reach) ** 2)) * inside * strength
    glow[from] = Math.max(glow[from], getGlow(behind) * near)
    if (isHead) heads[from] = Math.max(heads[from], getHead(behind) * near)
  }
  // Between two people who change something at the same time, an arrow belongs to who is closer.
  const from = Number(glow[1] > glow[0])
  const lead = smooth(0.1, 0.5, Math.abs(glow[0] - glow[1]) / Math.max(glow[from], 0.01))
  const { dx, dy } = ways[from]
  return { strength: lead * Math.max(heads[from], GLOW * glow[from]), dx, dy }
}

/** How an arrow looks that has the alpha `rest` without the beam */
function getLook(rest: number, mark: number, light: number, { strength, dx, dy }: Beam): Look {
  // The arrows of the mark are larger, so it lies in front of the others.
  const scale = 0.84 + 0.36 * mark + 0.3 * strength
  const color = smooth(0, 0.35, Math.max(light, strength))
  if (dx === 1) return { scale, color, alpha: lerp(rest, 1, strength), dx, dy }
  // It goes dark for a moment, and comes back pointing the other way.
  if (strength < DARK) return { scale, color, alpha: rest * (1 - strength / DARK), dx: 1, dy: 0 }
  return { scale, color, alpha: (strength - DARK) / (1 - DARK), dx, dy }
}

/** The light this far behind the tip: an arrowhead */
function getHead(behind: number) {
  return smooth(0, 22, behind) * (1 - smooth(34, 84, behind))
}

/** The glow this far behind the tip. It comes and goes slowly, so that many in a row are one steady light. */
function getGlow(behind: number) {
  return smooth(0, 110, behind) * Math.exp(-Math.max(0, behind - 110) / 260)
}
