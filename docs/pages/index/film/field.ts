export { createField }
export type { Field, Signal }

import { type Wave, WAVE_SECONDS, getLook, getMark } from './light'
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

type Field = { draw(): void; stop(): void }
/** What someone did at a time in seconds, on its way to the other screen */
type Signal = { at: number; from: 0 | 1; place: Point; strength: number; reach: number; isHead: boolean }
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
    const isBeside = screens[1].left > screens[0].right
    for (const { x, y, mark } of arrows) {
      const look = getLook(x, y, mark, waves)
      const size = look.scale * look.way * scale
      const [dx, dy] = [Number(isBeside) * size, Number(!isBeside) * size]
      context.setTransform(dx, dy, -dy, dx, x * scale, y * scale)
      context.globalAlpha = look.alpha
      const color = Math.round(look.light * (COLORS - 1)) * stamps.height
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
      if (x < EDGE || y < EDGE) continue
      let mark = getMark(x, y, clientWidth, clientHeight)
      // Between the screens, only what someone does is seen.
      if (isBetween(x, y, first, second)) mark = 0
      arrows.push({ x, y, mark })
    }
  }
  return arrows
}

function isBetween(x: number, y: number, first: Box, second: Box) {
  if (second.left > first.right) return x > first.right - CELL && x < second.left + CELL
  return y > first.bottom - CELL && y < second.top + CELL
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
function getWave({ from, place, strength, reach, isHead }: Signal, seconds: number, [first, second]: Box[]): Wave {
  const back = 1 - 2 * from
  const wave = { from, strength, reach, isHead, seconds }
  if (second.left > first.right) {
    const y = first.top + (BAR + place.y) * first.scale
    const x = [first.right, second.left][from]
    return { ...wave, x, y, dx: back, dy: 0, length: second.left - first.right }
  }
  const x = lerp(first.left, first.right, place.w) + place.x * first.scale
  const y = [first.bottom, second.top][from]
  return { ...wave, x, y, dx: 0, dy: back, length: second.top - first.bottom }
}
