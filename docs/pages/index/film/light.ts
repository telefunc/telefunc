export { getLook, getMark, WAVE_SECONDS }
export type { Wave, Look }

import { clamp, lerp } from './time'

/** The logo as light: three arrowheads, one behind the other, on their way from one screen to the other. */
type Wave = {
  /** Where the tip starts, in CSS pixels */
  x: number
  y: number
  /** Its direction, one of the four */
  dx: number
  dy: number
  /** From one screen to the other */
  length: number
  strength: number
  seconds: number
}
type Look = { alpha: number; light: number; scale: number; angle: number }

const INK = 0.2
/** In CSS pixels a second */
const SPEED = 560
const WAVE_SECONDS = 1.5
/** How far an arrowhead's arms stay behind its tip, as in the logo */
const SLOPE = 0.62
/** The first arrowhead is the strongest */
const HEADS = [1, 0.7, 0.42]
const BETWEEN = 78

/** How strong an arrow is in the logo's mark, three arrowheads that get stronger, repeated across the whole stage */
function getMark(x: number, y: number, width: number, height: number) {
  const period = Math.max(width * 0.95, 760)
  const u = (((x + Math.abs(y - height * 0.56) * SLOPE) / period + 0.12) % 1) * 4
  const head = Math.floor(u)
  if (head > 2) return 0
  const part = u - head
  return smooth(0, 0.2, part) * (1 - smooth(0.45, 0.65, part)) * (1 - (2 - head) * 0.34)
}

/** How an arrow looks while the waves pass it. `passed` is how far the first light of the page is behind it. */
function getLook(x: number, y: number, mark: number, waves: Wave[], passed: number): Look {
  const isThere = smooth(0, 90, passed)
  let light = 0.75 * isThere * Math.exp(-Math.max(passed - 60, 0) / 120)
  let growth = 0
  let angle = 0
  for (const wave of waves) {
    const along = (x - wave.x) * wave.dx + (y - wave.y) * wave.dy
    const side = (y - wave.y) * wave.dx - (x - wave.x) * wave.dy
    const inside = smooth(-40, -8, along) * (1 - smooth(wave.length + 8, wave.length + 40, along))
    if (inside === 0) continue
    const behind = wave.seconds * SPEED - along - SLOPE * Math.abs(side)
    const own = getLight(behind) * inside * wave.strength
    angle += getAngle(wave, side) * getTurn(behind) * inside
    if (own <= light) continue
    light = own
    growth = own
  }
  return {
    alpha: lerp(INK * (0.2 + 1.3 * mark), 1, light) * isThere,
    light: smooth(0, 0.3, light),
    // The arrows of the mark are larger, so it lies in front of the others
    scale: 0.84 + 0.36 * mark + 0.45 * growth,
    angle: Math.max(-Math.PI, Math.min(Math.PI, angle)),
  }
}

/** The light this far behind the tip: sharp in front of each arrowhead, and a glow that stays for a moment */
function getLight(behind: number) {
  if (behind < 0) return 0
  let light = 0.14 * smooth(0, 30, behind) * Math.exp(-behind / 220)
  for (const [i, strength] of HEADS.entries()) {
    const own = behind - i * BETWEEN
    light = Math.max(light, strength * smooth(0, 16, own) * (1 - smooth(34, 62, own)))
  }
  return light
}

/** An arrow points the wave's way before the light comes, and turns back when it's gone. */
function getTurn(behind: number) {
  return smooth(-110, -10, behind) * (1 - smooth(270, 470, behind))
}

/** The arrows of both arms turn away from the tip. */
function getAngle({ dx, dy }: Wave, side: number) {
  if (dy !== 0) return (dy * Math.PI) / 2
  if (dx > 0) return 0
  return Math.PI * Math.sign(side || 1)
}

function smooth(from: number, to: number, value: number) {
  const k = clamp((value - from) / (to - from))
  return k * k * (3 - 2 * k)
}
