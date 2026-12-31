export { getLook, getMark, toBeam }
export type { Beam, Look }

import { clamp, lerp } from './time'

/** Light on its way along a line. All lengths are in CSS pixels. */
type Beam = {
  x: number
  y: number
  /** Its direction, one of the four */
  dx: number
  dy: number
  length: number
  /** How far it reaches to each side */
  reach: number
  /** 0 when it starts, 1 when its end has passed */
  progress: number
}
type Look = { alpha: number; light: number; scale: number; flip: number; angle: number }

const INK = 0.2

function toBeam([x, y]: number[], [toX, toY]: number[], reach: number, progress: number): Beam {
  const length = Math.hypot(toX - x, toY - y)
  return { x, y, dx: (toX - x) / length, dy: (toY - y) / length, length, reach, progress }
}

/** How strong an arrow is in the logo's mark, three arrowheads that get stronger, repeated across the whole stage */
function getMark(x: number, y: number, width: number, height: number) {
  const period = Math.max(width * 0.95, 760)
  const u = (((x + Math.abs(y - height * 0.56) * 0.62) / period + 0.12) % 1) * 4
  const head = Math.floor(u)
  if (head > 2) return 0
  const part = u - head
  return smooth(0, 0.2, part) * (1 - smooth(0.45, 0.65, part)) * (1 - (2 - head) * 0.34)
}

/** How an arrow looks while the beams pass it. `passed` is how far the first wave of light is behind it. */
function getLook(x: number, y: number, mark: number, beams: Beam[], passed: number): Look {
  const isThere = smooth(0, 90, passed)
  let light = 0.75 * isThere * Math.exp(-Math.max(passed - 60, 0) / 120)
  let growth = 0
  let [right, left, down, up] = [0, 0, 0, 0]
  for (const beam of beams) {
    const { wave, turn } = getPulse(x - beam.x, y - beam.y, beam)
    right = Math.max(right, turn * beam.dx)
    left = Math.max(left, -turn * beam.dx)
    down = Math.max(down, turn * beam.dy)
    up = Math.max(up, -turn * beam.dy)
    if (wave <= light) continue
    light = wave
    growth = wave * smooth(50, 120, beam.reach)
  }
  // Between two opposite ways an arrow flips, so it never points aside
  const flip = 1 - 2 * getLead(Math.max(left, up), Math.max(right, down))
  return {
    alpha: lerp(INK * (0.2 + 1.3 * mark), 1, light) * isThere * smooth(0, 0.7, Math.abs(flip)),
    light: smooth(0, 0.4, light),
    // The arrows of the mark are larger, so it lies in front of the others
    scale: 0.84 + 0.36 * mark + 0.7 * growth,
    flip,
    angle: (Math.PI / 2) * getLead(Math.max(down, up), Math.max(right, left)),
  }
}

/** An arrowhead of light, sharp in front and longer behind. With it, how much it turns the arrow. */
function getPulse(x: number, y: number, { dx, dy, length, reach, progress }: Beam) {
  const along = x * dx + y * dy
  const side = Math.abs(x * dy - y * dx)
  const inside = smooth(-30, 0, along) * (1 - smooth(length, length + 30, along))
  const area = (1 - smooth(0.35 * reach, reach, side)) * inside
  if (area === 0) return { wave: 0, turn: 0 }
  const behind = progress * (length + 0.6 * reach + 340) - along - 0.6 * side
  const wave = smooth(0, 34, behind) * Math.exp(-Math.max(behind - 34, 0) / 84)
  // The arrow turns before the light comes, and slowly turns back after it
  const turn = smooth(-150, 30, behind) * (1 - smooth(130, 420, behind)) * smooth(0, 0.16, progress)
  return { wave: wave * area, turn: turn * area }
}

/** From 0 to 1 as one direction becomes stronger than the opposite one */
function getLead(own: number, opposite: number) {
  return smooth(0.1, 0.9, own / (own + opposite + 0.1))
}

function smooth(from: number, to: number, value: number) {
  const k = clamp((value - from) / (to - from))
  return k * k * (3 - 2 * k)
}
