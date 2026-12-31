export { createField }
export type { Field, FieldWindow }

import { type Box, getBoxes, getLines, getRoom, getRow } from './boxes'
import { type Beam, type Wave, getBeam, getLook } from './light'
import { getMark } from './mark'
import { type Moment, getGap, getScreens, getWaves } from './picture'
import { type Ink, createInk } from './stamps'
import { type Swell, createSwell } from './swell'

const MAX_PIXELS = 8_300_000
const CELL = 26
/** How far the light around the pointer reaches, in pixels */
const REACH = 110
/** The mark goes along with the page, slower than its content. */
const DRIFT = 0.35
const RIPPLE_SECONDS = 0.8
/** The content of the sections. The arrows are in the empty places between them. */
const BLOCKS = '.film, .screencasts, .comparison, .features, .stack, .closing'
/** What is written in these places */
const TEXTS = 'h1, h2, p, footer, .next > *'
const STILL: Beam = { strength: 0, dx: 1, dy: 0 }

type Field = {
  /** Draws the arrows behind the page until the returned function is called */
  start(canvas: HTMLCanvasElement): (() => void) | undefined
  /** Shows the arrows in a dark picture too */
  open(picture: Element, getMoment: () => Moment): FieldWindow
}
type FieldWindow = { draw(): void; close(): void }
type Picture = { element: Element; getMoment: () => Moment; isResting: boolean }
/** Where arrows are. `getPlace` tells how much room one has there, how visible it is at rest, and the light that passes. */
type Area = {
  box: Box
  ink: Ink
  getPlace(x: number, y: number): { room: number; rest: number; mark: number; beam: Beam }
}

function createField(): Field {
  const pictures = new Set<Picture>()
  let drawPicture = (_picture: Picture) => {}

  const start = (canvas: HTMLCanvasElement) => {
    const context = canvas.getContext('2d')
    const page = canvas.parentElement
    if (!context || !page) return
    const isStill = matchMedia('(prefers-reduced-motion: reduce)')
    const pointer = { x: 0, y: 0, strength: 0 }
    const target = { x: 0, y: 0, strength: 0 }
    let press: { x: number; y: number; at: number } | undefined
    let swell: Swell | undefined
    const hero = page.querySelector('.hero')
    let scale = 1
    let cell = CELL
    let middle = 0
    let inks = new Map<Element, Ink>()
    let frame = 0

    const resize = () => {
      const { clientWidth, clientHeight } = canvas
      scale = Math.min(devicePixelRatio, Math.sqrt(MAX_PIXELS / (clientWidth * clientHeight)))
      canvas.width = Math.round(clientWidth * scale)
      canvas.height = Math.round(clientHeight * scale)
      // Every arrow covers the same pixels of its cell. One column is in the middle of the page.
      cell = Math.round(CELL * scale) / scale
      middle = Math.round((clientWidth / 2) * scale) / scale
      forgetInks()
    }
    const forgetInks = () => {
      inks = new Map()
      draw(performance.now())
    }
    const getInk = (element: Element) => {
      const ink = inks.get(element) ?? createInk(element, scale)
      inks.set(element, ink)
      return ink
    }

    const getLight = (x: number, y: number, now: number) => {
      const near = Math.hypot(x - pointer.x, y - pointer.y) / REACH
      let light = 0.4 * pointer.strength * Math.exp(-near * near)
      if (press) {
        const age = (now - press.at) / RIPPLE_SECONDS / 1000
        const ring = (Math.hypot(x - press.x, y - press.y) - 320 * age) / 40
        light = Math.max(light, 0.6 * Math.max(0, 1 - age) * Math.exp(-ring * ring))
      }
      return light
    }

    const drawArrows = ({ box, ink, getPlace }: Area, now: number) => {
      context.save()
      context.setTransform(scale, 0, 0, scale, 0, 0)
      context.beginPath()
      context.rect(box.left, box.top, box.right - box.left, box.bottom - box.top)
      context.clip()
      for (let y = getFirst(cell / 2, box.top, cell); y < box.bottom + cell; y += cell) {
        for (let x = getFirst(middle, box.left, cell); x < box.right + cell; x += cell) {
          const { room, rest, mark, beam } = getPlace(x, y)
          if (room === 0) continue
          const light = getLight(x, y, now)
          const look = getLook(rest + (ink.lightAlpha - rest) * light, mark, light, beam)
          const alpha = look.alpha * room
          if (alpha < 0.004) continue
          const [dx, dy] = [look.dx * look.scale * scale, look.dy * look.scale * scale]
          context.setTransform(dx, dy, -dy, dx, x * scale, y * scale)
          context.globalAlpha = alpha
          ink.stamp(context, look.color)
        }
      }
      context.restore()
    }

    drawPicture = (picture) => {
      const screens = getScreens(picture.element)
      const waves = getWaves(picture.getMoment(), screens)
      // Nothing moves until the next change
      if (picture.isResting && waves.length === 0) return
      picture.isResting = waves.length === 0
      const ink = getInk(picture.element)
      const { box: gap, getEdge } = getGap(screens)
      context.setTransform(scale, 0, 0, scale, 0, 0)
      context.clearRect(gap.left, gap.top, gap.right - gap.left, gap.bottom - gap.top)
      const getPlace = (x: number, y: number) => {
        return { room: getEdge(x, y), rest: 0.2 * ink.alpha, mark: 0, beam: getBeam(x, y, waves) }
      }
      drawArrows({ box: gap, ink, getPlace }, performance.now())
    }
    const draw = (now: number) => {
      const { clientWidth, clientHeight } = canvas
      const box = { left: 0, top: 0, right: clientWidth, bottom: clientHeight }
      const ink = getInk(canvas)
      const lines = getBoxes(page, TEXTS, clientHeight, getLines)
      const contents = [...lines, ...getBoxes(page, BLOCKS, clientHeight, getRow)]
      const heroBottom = hero?.getBoundingClientRect().bottom ?? 0
      let shift = DRIFT * scrollY
      if (isStill.matches) shift = 0
      const getPlace = (x: number, y: number) => {
        const room = getRoom(x, y, contents)
        // Behind the headline, the arrows are seen only in the light.
        if (y < heroBottom) return { room, rest: 0, mark: 0, beam: swell?.getBeam(x, y, now) ?? STILL }
        const mark = getMark(x - shift, y, clientWidth, clientHeight)
        return { room, rest: ink.alpha * (0.2 + 1.3 * mark), mark, beam: STILL }
      }
      context.setTransform(scale, 0, 0, scale, 0, 0)
      context.clearRect(0, 0, clientWidth, clientHeight)
      swell?.drawGlow(context, ink.glow, now)
      drawArrows({ box, ink, getPlace }, now)
      for (const picture of pictures) {
        picture.isResting = false
        drawPicture(picture)
      }
    }

    /** Nothing moves by itself, so it is drawn only while something changes. */
    const loop = (now: number) => {
      frame = 0
      pointer.x += (target.x - pointer.x) * 0.12
      pointer.y += (target.y - pointer.y) * 0.12
      pointer.strength += (target.strength - pointer.strength) * 0.08
      if (press && now - press.at > 1000 * RIPPLE_SECONDS) press = undefined
      if (swell?.isOver(now)) swell = undefined
      draw(now)
      const distance = Math.hypot(target.x - pointer.x, target.y - pointer.y)
      if (press || swell || distance > 0.5 || Math.abs(target.strength - pointer.strength) > 0.01) wake()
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
    const sweep = () => {
      if (isStill.matches || swell || !hero) return
      swell = createSwell(hero)
      wake()
    }
    const send = ({ target }: Event) => {
      if (target instanceof Element && target.closest('.action')) sweep()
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
    addEventListener('pointerover', send, options)
    addEventListener('focusin', send, options)
    document.documentElement.addEventListener('pointerleave', hidePointer, options)
    const theme = new MutationObserver(forgetInks)
    theme.observe(document.documentElement, { attributeFilter: ['class'] })
    const size = new ResizeObserver(resize)
    size.observe(canvas)
    sweep()
    return () => {
      cancelAnimationFrame(frame)
      events.abort()
      theme.disconnect()
      size.disconnect()
      drawPicture = () => {}
    }
  }

  return {
    start,
    open(element, getMoment) {
      const picture = { element, getMoment, isResting: false }
      pictures.add(picture)
      return { draw: () => drawPicture(picture), close: () => pictures.delete(picture) }
    },
  }
}

/** The first of the places `origin`, `origin + step`, … that is at `from` or right before it */
function getFirst(origin: number, from: number, step: number) {
  return origin + Math.floor((from - origin) / step) * step
}
