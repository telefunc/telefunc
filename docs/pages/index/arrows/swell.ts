export { createGlow, createOpening, createSend, getSwell, hideAhead }
export type { Swell }

import { smooth } from '../film/time'
import type { Beam } from './light'

/** The logo's three arrowheads, on their way from a place to both sides */
type Swell = {
  x: number
  y: number
  start: number
  end: number
  /** In pixels a second */
  speed: number
  /** How far from its start it is seen, or everywhere, with no arrows ahead of it yet */
  reach: number | 'everywhere'
  /** How long the light behind its tip is */
  tail: number
}

/** How far an arrowhead's arms stay behind its tip, as in the logo */
const SLOPE = 0.62
const HEADS = [1, 0.65, 0.35]
const HEAD_GAP = 130
/** How many pixels of the page one of the light's has */
const GLOW_SIZE = 8

type Pen = CanvasRenderingContext2D | OffscreenCanvasRenderingContext2D

/** The first one: it leaves the arrows behind it */
function createOpening({ clientWidth, clientHeight }: Element): Swell {
  const [x, y] = [clientWidth / 2, clientHeight * 0.42]
  const start = performance.now()
  const speed = 1000
  const tail = getTail()
  const seconds = (x + SLOPE * (clientHeight - y) + tail) / speed
  return { x, y, start, end: start + 1000 * seconds, speed, reach: 'everywhere', tail }
}

/** The one of a button */
function createSend(button: Element): Swell {
  const { left, top, width, height } = button.getBoundingClientRect()
  const start = performance.now()
  const [x, y] = [left + width / 2, top + height / 2]
  return { x, y, start, end: start + 1500, speed: 1100, reach: 760, tail: getTail() }
}

/** Short enough that the page is never all yellow */
function getTail() {
  return Math.min(420, 0.35 * innerWidth)
}

/** The light on an arrow, and how much of the arrow is there */
function getSwell({ start, speed, reach, ...from }: Swell, x: number, y: number, now: number): Beam & { part: number } {
  const [dx, dy] = [x - from.x, y - from.y]
  const behind = getTip(start, speed, now) - Math.abs(dx) - SLOPE * Math.abs(dy)
  let strength = 0
  for (const [i, head] of HEADS.entries()) {
    const inHead = behind - HEAD_GAP * i
    strength = Math.max(strength, head * smooth(0, 24, inHead) * (1 - smooth(40, 96, inHead)))
  }
  // The arrows to its left point left while they are lit.
  let way = 1
  if (dx < 0) way = -1
  if (reach === 'everywhere') return { strength: 0.9 * strength, dx: 1, dy: 0, part: smooth(0, 90, behind) }
  const far = smooth(0.4 * reach, reach, Math.hypot(dx, 1.4 * dy))
  return { strength: 0.9 * strength * (1 - far), dx: way, dy: 0, part: 1 }
}

/** The light that it travels in. It is soft, so a small picture is enough. */
function createGlow() {
  const canvas = new OffscreenCanvas(1, 1)
  const pen = canvas.getContext('2d')
  return ({ x, y, start, end, speed, reach, tail }: Swell, color: string, now: number) => {
    if (!pen) return canvas
    canvas.width = Math.ceil(innerWidth / GLOW_SIZE)
    canvas.height = Math.ceil(innerHeight / GLOW_SIZE)
    pen.scale(1 / GLOW_SIZE, 1 / GLOW_SIZE)
    const tip = getTip(start, speed, now)
    pen.globalAlpha = 1 - smooth(start + 0.55 * (end - start), end, now)
    fillAround(pen, x, y, tip - tail, tip, [
      [0, 'transparent'],
      [0.8, '#000'],
      [1, 'transparent'],
    ])
    pen.globalAlpha = 1
    pen.globalCompositeOperation = 'source-in'
    if (reach !== 'everywhere') {
      const near = pen.createRadialGradient(0, 0, 0, 0, 0, reach)
      near.addColorStop(0.1, '#000')
      near.addColorStop(1, 'transparent')
      pen.fillStyle = near
      pen.save()
      pen.translate(x, y)
      pen.scale(1, 1 / 1.9)
      pen.fillRect(-2 * innerWidth, -4 * innerHeight, 4 * innerWidth, 8 * innerHeight)
      pen.restore()
    }
    pen.fillStyle = color
    pen.fillRect(0, 0, innerWidth, innerHeight)
    return canvas
  }
}

/** Takes away the arrows that the first one hasn't reached */
function hideAhead(context: CanvasRenderingContext2D, { x, y, start, speed, reach }: Swell, now: number) {
  if (reach !== 'everywhere') return
  const tip = getTip(start, speed, now)
  context.globalCompositeOperation = 'destination-out'
  fillAround(context, x, y, tip - 90, tip, [
    [0, 'transparent'],
    [1, '#000'],
  ])
  context.globalCompositeOperation = 'source-over'
}

function getTip(start: number, speed: number, now: number) {
  return (speed * Math.max(0, now - start)) / 1000
}

/** Fills the page with a gradient from one distance to the other. The lines of one distance are arrowheads to both sides. */
function fillAround(pen: Pen, x: number, y: number, from: number, to: number, stops: [place: number, color: string][]) {
  const length = 1 + SLOPE ** 2
  for (const way of [-1, 1]) {
    for (const height of [-1, 1]) {
      const [dx, dy] = [way / length, (height * SLOPE) / length]
      const gradient = pen.createLinearGradient(x + dx * from, y + dy * from, x + dx * to, y + dy * to)
      for (const [place, color] of stops) gradient.addColorStop(place, color)
      pen.fillStyle = gradient
      pen.fillRect(x, y, way * innerWidth, height * innerHeight)
    }
  }
}
