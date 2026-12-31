export { createField }
export type { Field, Signal }

import { type Beam, type Look, getLook, getMark, toBeam } from './light'
import type { Point } from './places'
import { clamp, lerp } from './time'

const MAX_PIXELS = 8_300_000
const CELL = 26
/** The name above a screen */
const BAR = 40
/** How long the light of a signal is seen, in seconds */
const DURATION = 0.75
const FADE = 1.4
const INTRO = 1500
/** How many colors there are from ink to light */
const COLORS = 17
/** The side of an arrow's stamp */
const STAMP = 18

type Field = { draw(): void; stop(): void }
/** Light that runs through the arrows at a time in seconds: from one screen to the other, or from between them to both */
type Signal = { at: number; from: 0 | 1 | 'middle'; place: Point; reach: number }
type Box = { left: number; top: number; right: number; bottom: number; scale: number }
type Arrow = { x: number; y: number; mark: number }

/** Draws the arrows as they are at the film's time */
function createField(
  canvas: HTMLCanvasElement,
  getMoment: () => { time: number; signals: Signal[] },
): Field | undefined {
  // A WebGL canvas makes the browser wait for the graphics card in every frame.
  const context = canvas.getContext('2d')
  if (!context) return
  const still = matchMedia('(prefers-reduced-motion: reduce)')
  const opened = performance.now()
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
    arrows = getArrows(clientWidth, clientHeight, scale).filter((arrow) => !isCovered(arrow, screens))
    stamps = createStamps(scale * 1.5)
    isResting = false
    draw()
  }

  const draw = () => {
    if (screens.length < 2) return
    const { time, signals } = getMoment()
    const lit = signals.filter(({ at }) => time >= at && time < at + DURATION * FADE)
    // Nothing moves until the next signal
    if (isResting && lit.length === 0) return
    let intro = clamp((performance.now() - opened) / INTRO)
    if (still.matches) intro = 1
    isResting = lit.length === 0 && intro === 1

    const { clientWidth, clientHeight } = canvas
    const beams = lit.flatMap((signal) => getBeams(signal, (time - signal.at) / DURATION, screens))
    // The first wave of light spreads from under the headline, and leaves the arrows behind it
    let spread = Infinity
    if (intro < 1) spread = intro * (Math.hypot(clientWidth, clientHeight) * 0.75 + 420)
    context.resetTransform()
    context.clearRect(0, 0, canvas.width, canvas.height)
    for (const { x, y, mark } of arrows) {
      const fromMiddle = Math.hypot(x - clientWidth / 2, (y - clientHeight * 0.42) * 1.25)
      const look = getLook(x, y, mark, beams, spread - fromMiddle)
      if (look.alpha < 0.01) continue
      context.globalAlpha = look.alpha
      place(context, x, y, scale, look)
      const color = Math.round(look.light * (COLORS - 1)) * stamps.height
      context.drawImage(stamps, color, 0, stamps.height, stamps.height, -STAMP / 2, -STAMP / 2, STAMP, STAMP)
    }
  }

  const observer = new ResizeObserver(resize)
  observer.observe(canvas)
  return { draw, stop: () => observer.disconnect() }
}

function place(context: CanvasRenderingContext2D, x: number, y: number, pixels: number, look: Look) {
  const along = Math.cos(look.angle) * look.scale * pixels
  const across = Math.sin(look.angle) * look.scale * pixels
  context.setTransform(along * look.flip, across * look.flip, -across, along, x * pixels, y * pixels)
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

/** Every arrow covers the same pixels of its cell, and one column is in the middle */
function getArrows(width: number, height: number, scale: number) {
  const cell = Math.round(CELL * scale) / scale
  const middle = Math.round((width / 2) * scale) / scale
  const arrows: Arrow[] = []
  for (let x = middle % cell; x < width + cell / 2; x += cell) {
    for (let y = cell / 2; y < height + cell / 2; y += cell) {
      arrows.push({ x, y, mark: getMark(x, y, width, height) })
    }
  }
  return arrows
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

/** The ways of a signal between the screens, which are beside or above each other */
function getBeams({ from, place, reach }: Signal, progress: number, [first, second]: Box[]): Beam[] {
  const isBeside = second.left > first.right
  const x = lerp(first.left, first.right, place.w) + place.x * first.scale
  const y = first.top + (BAR + place.y) * first.scale
  let ends = [
    [first.right, y],
    [second.left, y],
  ]
  if (!isBeside) {
    ends = [
      [x, first.bottom],
      [x, second.top],
    ]
  }
  const [start, end] = ends
  const middle = [(start[0] + end[0]) / 2, (start[1] + end[1]) / 2]
  if (from === 'middle') return [toBeam(middle, start, reach, progress), toBeam(middle, end, reach, progress)]
  if (from === 1) return [toBeam(end, start, reach, progress)]
  return [toBeam(start, end, reach, progress)]
}
