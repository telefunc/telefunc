export { createField }
export type { Field, Signal }

import { type Wave, WAVE_SECONDS, getLight, smooth } from './light'
import type { Point } from './places'
import { lerp } from './time'

const MAX_PIXELS = 8_300_000
const CELL = 26
/** An arrow this close to the edge would be cut off */
const EDGE = 10
/** The name above a screen */
const BAR = 40
/** How many colors there are from ink to light */
const COLORS = 17
/** The side of an arrow's stamp */
const STAMP = 18
/** How much of an arrow is seen without light, and with all of it */
const DIM = 0.09
const BRIGHT = 0.72

type Field = { draw(): void; stop(): void }
/** What someone did at a time in seconds, on its way to the other screen */
type Signal = { at: number; from: 0 | 1; place: Point; strength: number; reach: number }
type Box = { left: number; top: number; right: number; bottom: number; scale: number }
/** It points from the screen `from` to the other one. */
type Arrow = { x: number; y: number; from: 0 | 1; dx: number; dy: number }

/** Draws the arrows as they are at the film's time */
function createField(
  canvas: HTMLCanvasElement,
  getMoment: () => { time: number; signals: Signal[] },
): Field | undefined {
  // A WebGL canvas makes the browser wait for the graphics card in every frame.
  const context = canvas.getContext('2d')
  if (!context) return
  let screens: Box[] = []
  let arrows: Arrow[] = []
  let stamps = createStamps(1)
  let scale = 1
  let isResting = false

  const resize = () => {
    const { clientWidth, clientHeight } = canvas
    scale = Math.min(devicePixelRatio, Math.sqrt(MAX_PIXELS / (clientWidth * clientHeight)))
    canvas.width = Math.round(clientWidth * scale)
    canvas.height = Math.round(clientHeight * scale)
    screens = getScreens(canvas)
    arrows = getArrows(canvas, scale, screens).filter((arrow) => !isCovered(arrow, screens))
    stamps = createStamps(scale * 1.5)
    isResting = false
    draw()
  }

  const draw = () => {
    if (screens.length < 2) return
    const { time, signals } = getMoment()
    const lit = signals.filter(({ at }) => time >= at && time < at + WAVE_SECONDS)
    // Nothing moves until the next signal
    if (isResting && lit.length === 0) return
    isResting = lit.length === 0
    const waves = lit.map((signal) => getWave(signal, time - signal.at, screens))
    context.resetTransform()
    context.clearRect(0, 0, canvas.width, canvas.height)
    for (const { x, y, from, dx, dy } of arrows) {
      const light = getLight(x, y, from, waves)
      const size = scale * lerp(0.9, 1.1, light)
      context.setTransform(dx * size, dy * size, -dy * size, dx * size, x * scale, y * scale)
      context.globalAlpha = lerp(DIM, BRIGHT, light)
      const color = Math.round(smooth(0, 0.35, light) * (COLORS - 1)) * stamps.height
      context.drawImage(stamps, color, 0, stamps.height, stamps.height, -STAMP / 2, -STAMP / 2, STAMP, STAMP)
    }
  }

  const observer = new ResizeObserver(resize)
  observer.observe(canvas)
  return { draw, stop: () => observer.disconnect() }
}

/** The arrow in each color, side by side: a graphics card copies pictures much faster than it draws lines */
function createStamps(scale: number) {
  const stamps = document.createElement('canvas')
  stamps.height = Math.ceil(STAMP * scale)
  stamps.width = stamps.height * COLORS
  const context = stamps.getContext('2d')
  if (!context) return stamps
  context.scale(stamps.height / STAMP, stamps.height / STAMP)
  context.lineWidth = 2.1
  context.lineCap = 'round'
  context.lineJoin = 'round'
  for (let i = 0; i < COLORS; i++) {
    const light = i / (COLORS - 1)
    context.strokeStyle = `rgb(255 ${lerp(255, 227, light)} ${lerp(245, 23, light)})`
    context.stroke(new Path2D('M6.1 3.7 11.9 9 6.1 14.3'))
    context.translate(STAMP, 0)
  }
  return stamps
}

/** Two lanes: one half of the arrows points to one screen, the other half to the other. Every arrow covers the same
 *  pixels of its cell. */
function getArrows({ clientWidth, clientHeight }: HTMLCanvasElement, scale: number, [first, second]: Box[]) {
  const arrows: Arrow[] = []
  if (!second) return arrows
  const cell = Math.round(CELL * scale) / scale
  const isBeside = second.left > first.right
  const middle = getMiddle(first, second)
  const [left, top] = [middle.x, middle.y].map((at) => Math.round(at * scale) / scale)
  // One column or row is in the middle between the screens, and none is between the lanes.
  let [column, row, dx, dy] = [left + cell / 2, top, 0, 1]
  if (isBeside) [column, row, dx, dy] = [left, top + cell / 2, 1, 0]
  for (let x = column % cell; x < clientWidth - EDGE; x += cell) {
    for (let y = row % cell; y < clientHeight - EDGE; y += cell) {
      if (x < EDGE || y < EDGE) continue
      const side = (x - left) * dy + (y - top) * dx
      if (side < 0) arrows.push({ x, y, from: 0, dx, dy })
      else arrows.push({ x, y, from: 1, dx: -dx, dy: -dy })
    }
  }
  return arrows
}

/** Of the space between the screens, which are beside or above each other */
function getMiddle(first: Box, second: Box) {
  if (second.left > first.right) return { x: (first.right + second.left) / 2, y: (first.top + first.bottom) / 2 }
  return { x: (first.left + first.right) / 2, y: (first.bottom + second.top) / 2 }
}

/** Whether a screen is in front of all of the arrow */
function isCovered({ x, y }: Arrow, screens: Box[]) {
  return screens.some(({ left, top, right, bottom }) => {
    return x > left + CELL && x < right - CELL && y > top + CELL && y < bottom - CELL
  })
}

function getScreens(canvas: HTMLCanvasElement): Box[] {
  const origin = canvas.getBoundingClientRect()
  const screens = canvas.parentElement?.querySelectorAll('.screen') ?? []
  return [...screens].map((screen) => {
    const { left, top, right, bottom } = screen.getBoundingClientRect()
    return {
      left: left - origin.left,
      top: top - origin.top,
      right: right - origin.left,
      bottom: bottom - origin.top,
      scale: (right - left) / screen.clientWidth,
    }
  })
}

/** The way of a change through its lane. It starts as high in the lane as it happened on the screen. */
function getWave({ from, place, strength, reach }: Signal, seconds: number, [first, second]: Box[]): Wave {
  const back = 1 - 2 * from
  const { x, y } = getMiddle(first, second)
  const wave = { from, strength, reach, seconds }
  if (second.left > first.right) {
    const start = [first.top, y][from] + ((BAR + place.y) * first.scale) / 2
    return {
      ...wave,
      x: [first.right, second.left][from],
      y: start,
      dx: back,
      dy: 0,
      length: second.left - first.right,
    }
  }
  const start = [first.left, x][from] + (lerp(0, first.right - first.left, place.w) + place.x * first.scale) / 2
  return { ...wave, x: start, y: [first.bottom, second.top][from], dx: 0, dy: back, length: second.top - first.bottom }
}
