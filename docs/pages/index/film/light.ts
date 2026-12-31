export { getLook, getMark, WAVE_SECONDS }
export type { Wave, Look }

import { clamp, lerp } from './time'

/** An arrowhead of light on its way from one screen to the other */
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
  /** How far to both sides of its tip it is seen */
  reach: number
  seconds: number
}
type Look = { alpha: number; light: number; scale: number; angle: number }

const INK = 0.2
/** In CSS pixels a second */
const SPEED = 900
const WAVE_SECONDS = 1.2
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
  let light = 0
  let [left, up, down] = [0, 0, 0]
  let bend = 1
  for (const wave of waves) {
    const along = (x - wave.x) * wave.dx + (y - wave.y) * wave.dy
    const inside = smooth(-40, -8, along) * (1 - smooth(wave.length + 8, wave.length + 40, along))
    if (inside === 0) continue
    const side = (y - wave.y) * wave.dx - (x - wave.x) * wave.dy
    const near = Math.exp(-((side / wave.reach) ** 2)) * inside
    if (near < 0.02) continue
    const behind = wave.seconds * SPEED - along - SLOPE * Math.abs(side)
    light = Math.max(light, getLight(behind) * near * wave.strength)
    const turn = getTurn(behind) * smooth(0, 0.6, near)
    if (-wave.dx * turn > left) bend = Math.sign(side) || 1
    left = Math.max(left, -wave.dx * turn)
    up = Math.max(up, -wave.dy * turn)
    down = Math.max(down, wave.dy * turn)
  }
  return {
    alpha: lerp(INK * (0.2 + 1.3 * mark), 1, light),
    light: smooth(0, 0.3, light),
    // The arrows of the mark are larger, so it lies in front of the others
    scale: 0.84 + 0.36 * mark + 0.45 * light,
    // Above and below the tip, they turn away from it
    angle: Math.PI * left * bend + (Math.PI / 2) * (down - up),
  }
}

/** The light this far behind the tip: sharp in front, and a glow that stays for a moment */
function getLight(behind: number) {
  const front = smooth(0, 16, behind)
  return front * Math.max(1 - smooth(30, 62, behind), 0.13 * Math.exp(-behind / 260))
}

/** An arrow points the wave's way before the light comes, and turns back when it's gone. */
function getTurn(behind: number) {
  return smooth(-120, -10, behind) * (1 - smooth(360, 640, behind))
}

function smooth(from: number, to: number, value: number) {
  const k = clamp((value - from) / (to - from))
  return k * k * (3 - 2 * k)
}
