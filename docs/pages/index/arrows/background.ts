export { startBackground }

import { lerp, smooth } from '../film/time'
import { getMark } from './mark'
import { createStamps, drawStamp } from './stamps'

const MAX_PIXELS = 8_300_000
const CELL = 26
/** How far the light around the pointer reaches, in pixels */
const REACH = 110
/** The mark goes along with the page, slower than its content. */
const DRIFT = 0.35
const RIPPLE_SECONDS = 0.8
/** The wave of the button: the logo's three arrowheads, to both sides */
const WAVE_SECONDS = 1.5
const HEADS = [1, 0.65, 0.35]
/** What is written on the background itself */
const TEXTS = 'h1, h2, p, footer, .features :is(strong, a > span), .next > *'
/** What hides the background */
const SURFACES = '.film, .screencasts li, table, .features svg, .stack a, .closing'
/** How close to a text the arrows fade away */
const CLOSE = 34

type Style = { ink: string; light: string; inkAlpha: number; lightAlpha: number }

/** Draws the arrows behind the page until the returned function is called */
function startBackground(canvas: HTMLCanvasElement) {
  const context = canvas.getContext('2d')
  if (!context) return
  const isStill = matchMedia('(prefers-reduced-motion: reduce)')
  const pointer = { x: 0, y: 0, strength: 0 }
  const target = { x: 0, y: 0, strength: 0 }
  let press: { x: number; y: number; at: number } | undefined
  let wave: { x: number; y: number; at: number } | undefined
  let style = readStyle(canvas)
  let stamps = createStamps(1, style.ink, style.light)
  let scale = 1
  let frame = 0

  const resize = () => {
    const { clientWidth, clientHeight } = canvas
    scale = Math.min(devicePixelRatio, Math.sqrt(MAX_PIXELS / (clientWidth * clientHeight)))
    canvas.width = Math.round(clientWidth * scale)
    canvas.height = Math.round(clientHeight * scale)
    readTheme()
  }
  const readTheme = () => {
    style = readStyle(canvas)
    stamps = createStamps(scale * 1.5, style.ink, style.light)
    layTiles()
    wake()
  }

  /** The arrows at rest are the same everywhere: an image that repeats, and needs no drawing. */
  const layTiles = () => {
    const cell = Math.round(CELL * scale)
    const tile = document.createElement('canvas')
    tile.width = cell
    tile.height = cell
    const pen = tile.getContext('2d')
    if (!pen) return
    pen.setTransform(0.84 * scale, 0, 0, 0.84 * scale, cell / 2, cell / 2)
    pen.globalAlpha = 0.2 * style.inkAlpha
    drawStamp(pen, stamps, 0)
    const middle = Math.round((canvas.clientWidth / 2) * scale)
    canvas.style.background = `url(${tile.toDataURL()}) ${(middle - cell / 2) / scale}px 0 / ${cell / scale}px`
  }

  const getLight = (x: number, y: number, now: number) => {
    const near = Math.hypot(x - pointer.x, y - pointer.y) / REACH
    let light = 0.3 * pointer.strength * Math.exp(-near * near)
    if (press) {
      const age = (now - press.at) / RIPPLE_SECONDS / 1000
      const ring = (Math.hypot(x - press.x, y - press.y) - 320 * age) / 40
      light = Math.max(light, 0.5 * Math.max(0, 1 - age) * Math.exp(-ring * ring))
    }
    return light
  }

  const draw = (now: number) => {
    const { clientWidth, clientHeight } = canvas
    context.resetTransform()
    context.clearRect(0, 0, canvas.width, canvas.height)
    const cell = Math.round(CELL * scale) / scale
    const middle = Math.round((clientWidth / 2) * scale) / scale
    let shift = DRIFT * scrollY
    if (isStill.matches) shift = 0
    const page = canvas.parentElement ?? document
    const allTexts = getBoxes(page, TEXTS, clientHeight, getLines)
    const allSurfaces = getBoxes(page, SURFACES, clientHeight, (surface) => [surface.getBoundingClientRect()])
    for (let y = cell / 2; y < clientHeight + cell; y += cell) {
      const texts = allTexts.filter(({ top, bottom }) => y > top - CLOSE && y < bottom + CLOSE)
      const surfaces = allSurfaces.filter(({ top, bottom }) => y > top + CELL && y < bottom - CELL)
      for (let x = middle % cell; x < clientWidth + cell; x += cell) {
        if (surfaces.some(({ left, right }) => x > left + CELL && x < right - CELL)) continue
        const mark = getMark(x - shift, y, clientWidth, clientHeight)
        const light = getLight(x, y, now)
        let strong = 0
        if (wave) strong = getWave(x - wave.x, y - wave.y, (now - wave.at) / WAVE_SECONDS / 1000)
        if (mark === 0 && Math.max(light, strong) < 0.01) continue
        // To the left of the button, the arrows in its light point left.
        let way = 1
        if (wave && x < wave.x && strong > 0.12) way = -1
        const size = scale * (0.84 + 0.36 * mark + 0.2 * strong)
        context.setTransform(size * way, 0, 0, size * way, x * scale, y * scale)
        const alpha = lerp(style.inkAlpha * (0.2 + 1.3 * mark), style.lightAlpha, light)
        context.globalAlpha = Math.max(alpha, 0.9 * strong) * getRoom(x, y, texts)
        drawStamp(context, stamps, smooth(0, 0.4, Math.max(light, strong)))
      }
    }
  }

  /** Nothing moves by itself, so it is drawn only while something changes. */
  const loop = (now: number) => {
    frame = 0
    pointer.x += (target.x - pointer.x) * 0.12
    pointer.y += (target.y - pointer.y) * 0.12
    pointer.strength += (target.strength - pointer.strength) * 0.08
    if (press && now - press.at > 1000 * RIPPLE_SECONDS) press = undefined
    if (wave && now - wave.at > 1000 * WAVE_SECONDS) wave = undefined
    draw(now)
    const distance = Math.hypot(target.x - pointer.x, target.y - pointer.y)
    if (press || wave || distance > 0.5 || Math.abs(target.strength - pointer.strength) > 0.01) wake()
  }
  const wake = () => {
    frame ||= requestAnimationFrame(loop)
  }

  const movePointer = ({ pointerType, clientX, clientY }: PointerEvent) => {
    if (pointerType !== 'mouse' || isStill.matches) return
    if (pointer.strength < 0.01) Object.assign(pointer, { x: clientX, y: clientY })
    Object.assign(target, { x: clientX, y: clientY, strength: 1 })
    wake()
  }
  const pressPointer = ({ clientX, clientY }: PointerEvent) => {
    if (isStill.matches) return
    press = { x: clientX, y: clientY, at: performance.now() }
    wake()
  }
  const sendWave = ({ target }: Event) => {
    if (isStill.matches || wave || !(target instanceof Element)) return
    const button = target.closest('.action')
    if (!button) return
    const { left, top, width, height } = button.getBoundingClientRect()
    wave = { x: left + width / 2, y: top + height / 2, at: performance.now() }
    wake()
  }
  const hidePointer = () => {
    target.strength = 0
    wake()
  }

  const events = new AbortController()
  const options = { signal: events.signal, passive: true }
  addEventListener('scroll', wake, options)
  addEventListener('pointermove', movePointer, options)
  addEventListener('pointerdown', pressPointer, options)
  addEventListener('pointerover', sendWave, options)
  addEventListener('focusin', sendWave, options)
  document.documentElement.addEventListener('pointerleave', hidePointer, options)
  const theme = new MutationObserver(readTheme)
  theme.observe(document.documentElement, { attributeFilter: ['class'] })
  const size = new ResizeObserver(resize)
  size.observe(canvas)
  return () => {
    cancelAnimationFrame(frame)
    events.abort()
    theme.disconnect()
    size.disconnect()
  }
}

/** The light this far from the button, `age` from 0 to 1 */
function getWave(x: number, y: number, age: number) {
  const tip = 1100 * age - Math.abs(x) - 0.62 * Math.abs(y)
  let light = 0
  for (const [i, strength] of HEADS.entries()) {
    const behind = tip - 130 * i
    light = Math.max(light, strength * smooth(0, 24, behind) * (1 - smooth(40, 96, behind)))
  }
  return light * (1 - smooth(300, 760, Math.hypot(x, 1.4 * y)))
}

/** The boxes in view of what `selector` finds */
function getBoxes(
  page: ParentNode,
  selector: string,
  height: number,
  measure: (element: Element) => Iterable<DOMRect>,
) {
  const boxes: DOMRect[] = []
  for (const element of page.querySelectorAll(selector)) {
    const { top, bottom } = element.getBoundingClientRect()
    if (bottom > 0 && top < height) boxes.push(...measure(element))
  }
  return boxes
}

/** Each line of a text, as long as its words */
function getLines(text: Element) {
  const range = document.createRange()
  range.selectNodeContents(text)
  return range.getClientRects()
}

/** From 0 on a text to 1 away from it */
function getRoom(x: number, y: number, texts: DOMRect[]) {
  let room = 1
  for (const { left, top, right, bottom } of texts) {
    const distance = Math.hypot(Math.max(left - x, 0, x - right), Math.max(top - y, 0, y - bottom))
    if (distance < CLOSE) room = Math.min(room, smooth(8, CLOSE, distance))
  }
  return room
}

/** The theme's colors, from the CSS of the canvas */
function readStyle(canvas: HTMLCanvasElement): Style {
  const css = getComputedStyle(canvas)
  return {
    ink: css.color,
    light: css.caretColor,
    inkAlpha: Number(css.getPropertyValue('--ink-alpha')),
    lightAlpha: Number(css.getPropertyValue('--light-alpha')),
  }
}
