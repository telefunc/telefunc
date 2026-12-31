export { createField }
export type { Field, Signal }

import { type Look, type Wave, WAVE_SECONDS, getLook, getMark } from './light'
import type { Point } from './places'
import { clamp, lerp } from './time'

const MAX_PIXELS = 8_300_000
const CELL = 26
/** An arrow this close to the edge would be cut off */
const EDGE = 10
/** The name above a screen */
const BAR = 40
const INTRO = 1500
/** How many colors there are from ink to light */
const COLORS = 17
/** The side of an arrow's stamp */
const STAMP = 18

type Field = { draw(): void; stop(): void }
/** A change that goes from one screen to the other, at a time in seconds */
type Signal = { at: number; from: 0 | 1; place: Point; strength: number }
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
    let intro = clamp((performance.now() - opened) / INTRO)
    if (still.matches) intro = 1
    isResting = lit.length === 0 && intro === 1

    const { clientWidth, clientHeight } = canvas
    const waves = lit.map((signal) => getWave(signal, time - signal.at, screens))
    // The first wave of light spreads from under the headline, and leaves the arrows behind it
    let spread = Infinity
    if (intro < 1) spread = intro * (Math.hypot(clientWidth, clientHeight) * 0.75 + 420)
    context.resetTransform()
    context.clearRect(0, 0, canvas.width, canvas.height)
    for (const { x, y, mark } of arrows) {
      const fromMiddle = Math.hypot(x - clientWidth / 2, (y - clientHeight * 0.42) * 1.25)
      const look = getLook(x, y, mark, waves, spread - fromMiddle)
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
  context.setTransform(along, across, -across, along, x * pixels, y * pixels)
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

/** Every arrow covers the same pixels of its cell. One column and one row are in the middle between the screens. */
function getArrows({ clientWidth, clientHeight }: HTMLCanvasElement, scale: number, [first, second]: Box[]) {
  const arrows: Arrow[] = []
  if (!second) return arrows
  const cell = Math.round(CELL * scale) / scale
  const middle = Math.round((clientWidth / 2) * scale) / scale
  let row = cell / 2
  if (second.top > first.bottom) row = Math.round(((first.bottom + second.top) / 2) * scale) / scale
  for (let x = middle % cell; x < clientWidth - EDGE; x += cell) {
    for (let y = row % cell; y < clientHeight - EDGE; y += cell) {
      if (x > EDGE && y > EDGE) arrows.push({ x, y, mark: getMark(x, y, clientWidth, clientHeight) })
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

/** The way of a change from one screen to the other, which are beside or above each other */
function getWave({ from, place, strength }: Signal, seconds: number, [first, second]: Box[]): Wave {
  const back = 1 - 2 * from
  if (second.left > first.right) {
    const y = first.top + (BAR + place.y) * first.scale
    const x = [first.right, second.left][from]
    return { x, y, dx: back, dy: 0, length: second.left - first.right, strength, seconds }
  }
  const x = lerp(first.left, first.right, place.w) + place.x * first.scale
  const y = [first.bottom, second.top][from]
  return { x, y, dx: 0, dy: back, length: second.top - first.bottom, strength, seconds }
}
