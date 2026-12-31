export { createField }
export type { Field, FieldPicture }

import { CLOSE, getBoxes, getLines, getRoom } from './boxes'
import { type Beam, type Wave, getBeam, getLook } from './light'
import { getMark } from './mark'
import { createInk } from './stamps'
import { type Swell, createGlow, createOpening, createSend, getSwell, hideAhead } from './swell'
import { type Box, type Moment, getScreens, getWaves } from './picture'

const MAX_PIXELS = 8_300_000
const CELL = 26
/** How far the light around the pointer reaches, in pixels */
const REACH = 110
/** The mark goes along with the page, slower than its content. */
const DRIFT = 0.35
const RIPPLE_SECONDS = 0.8
/** What hides the arrows */
const SURFACES = '.screen, .screencasts li, table, .features svg, .closing'
/** What is on the background itself: words, and what they keep away from as a whole */
const TEXTS = 'h1, h2, p, footer, .features :is(strong, a > span), .feature-soon, .next > *'
const WHOLES = '.stack, .film-pause'
const STILL: Beam = { strength: 0, dx: 1, dy: 0 }

type Field = {
  /** Draws the arrows behind the page until the returned function is called */
  start(canvas: HTMLCanvasElement): (() => void) | undefined
  /** Lights up the arrows between the two screens of a picture */
  add(picture: Element, getMoment: () => Moment): FieldPicture
}
type FieldPicture = { draw(): void; remove(): void }
type Picture = { element: Element; getMoment: () => Moment; isResting: boolean }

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
    if (!isStill.matches) swell = createOpening(canvas)
    let scale = 1
    let cell = CELL
    let middle = 0
    let ink = createInk(context, canvas, cell, scale)
    let texts: Box[] = []
    let surfaces: Box[] = []
    let frame = 0
    const getGlow = createGlow()

    const resize = () => {
      const { clientWidth, clientHeight } = canvas
      scale = Math.min(devicePixelRatio, Math.sqrt(MAX_PIXELS / (clientWidth * clientHeight)))
      canvas.width = Math.round(clientWidth * scale)
      canvas.height = Math.round(clientHeight * scale)
      // Every arrow covers the same pixels of its cell. One column is in the middle of the page.
      cell = Math.round(CELL * scale) / scale
      middle = Math.round((clientWidth / 2) * scale) / scale
      readTheme()
    }
    const readTheme = () => {
      ink = createInk(context, canvas, Math.round(CELL * scale), scale)
      draw(performance.now())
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

    const drawBox = (box: Box, waves: Wave[], now: number) => {
      const { clientWidth, clientHeight } = canvas
      const [left, top] = [Math.max(0, box.left), Math.max(0, box.top)]
      const [right, bottom] = [Math.min(clientWidth, box.right), Math.min(clientHeight, box.bottom)]
      if (right <= left || bottom <= top) return
      let shift = DRIFT * scrollY
      if (isStill.matches) shift = 0

      context.save()
      context.setTransform(scale, 0, 0, scale, 0, 0)
      context.beginPath()
      context.rect(left, top, right - left, bottom - top)
      context.clip()
      context.clearRect(left, top, right - left, bottom - top)
      if (ink.rest) {
        context.setTransform(1, 0, 0, 1, Math.round((middle - cell / 2) * scale), 0)
        context.fillStyle = ink.rest
        context.fillRect(-canvas.width, 0, 2 * canvas.width, canvas.height)
        context.setTransform(scale, 0, 0, scale, 0, 0)
      }
      if (swell) hideAhead(context, swell, now)

      for (let y = getFirst(cell / 2, top, cell); y < bottom + cell; y += cell) {
        const rowSurfaces = surfaces.filter((surface) => y > surface.top + CELL && y < surface.bottom - CELL)
        const rowTexts = texts.filter((text) => y > text.top - CLOSE && y < text.bottom + CLOSE)
        for (let x = getFirst(middle, left, cell); x < right + cell; x += cell) {
          if (rowSurfaces.some((surface) => x > surface.left + CELL && x < surface.right - CELL)) continue
          const room = getRoom(x, y, rowTexts)
          if (room < 1) {
            context.setTransform(scale, 0, 0, scale, 0, 0)
            context.clearRect(x - cell / 2, y - cell / 2, cell, cell)
          }
          if (room === 0) continue
          const mark = getMark(x - shift, y, clientWidth, clientHeight)
          const light = getLight(x, y, now)
          let beam = STILL
          let part = 1
          if (waves.length > 0) beam = getBeam(x, y, waves)
          if (swell) {
            const passing = getSwell(swell, x, y, now)
            part = passing.part
            if (passing.strength > beam.strength) beam = passing
          }
          if (room === 1 && mark === 0 && Math.max(light, beam.strength) < 0.01) continue
          const rest = ink.alpha * (0.2 + 1.3 * mark)
          const look = getLook(rest + (ink.lightAlpha - rest) * light, mark, light, beam)
          const [dx, dy] = [look.dx * look.scale * scale, look.dy * look.scale * scale]
          context.setTransform(dx, dy, -dy, dx, x * scale, y * scale)
          context.globalAlpha = look.alpha * room * part
          ink.stamp(context, look.color)
        }
      }
      if (swell) {
        context.setTransform(scale, 0, 0, scale, 0, 0)
        context.globalAlpha = 1
        context.globalCompositeOperation = 'destination-over'
        context.drawImage(getGlow(swell, ink.glow, now), 0, 0, innerWidth, innerHeight)
      }
      context.restore()
    }

    drawPicture = (picture) => {
      const waves = getWaves(picture.getMoment(), getScreens(picture.element))
      // Nothing moves until the next change
      if (picture.isResting && waves.length === 0) return
      picture.isResting = waves.length === 0
      drawBox(picture.element.getBoundingClientRect(), waves, performance.now())
    }
    const draw = (now: number) => {
      const { clientWidth, clientHeight } = canvas
      texts = [...getBoxes(page, TEXTS, clientHeight, getLines), ...getBoxes(page, WHOLES, clientHeight)]
      surfaces = getBoxes(page, SURFACES, clientHeight)
      const waves = [...pictures].flatMap(({ element, getMoment }) => getWaves(getMoment(), getScreens(element)))
      drawBox({ left: 0, top: 0, right: clientWidth, bottom: clientHeight }, waves, now)
    }

    /** Nothing moves by itself, so it is drawn only while something changes. */
    const loop = (now: number) => {
      frame = 0
      pointer.x += (target.x - pointer.x) * 0.12
      pointer.y += (target.y - pointer.y) * 0.12
      pointer.strength += (target.strength - pointer.strength) * 0.08
      if (press && now - press.at > 1000 * RIPPLE_SECONDS) press = undefined
      if (swell && now > swell.end) swell = undefined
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
    const send = ({ target }: Event) => {
      if (isStill.matches || swell || !(target instanceof Element)) return
      const button = target.closest('.action')
      if (!button) return
      swell = createSend(button)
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
    addEventListener('pointerover', send, options)
    addEventListener('focusin', send, options)
    document.documentElement.addEventListener('pointerleave', hidePointer, options)
    const theme = new MutationObserver(readTheme)
    theme.observe(document.documentElement, { attributeFilter: ['class'] })
    const size = new ResizeObserver(resize)
    size.observe(canvas)
    wake()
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
    add(element, getMoment) {
      const picture = { element, getMoment, isResting: false }
      pictures.add(picture)
      return { draw: () => drawPicture(picture), remove: () => pictures.delete(picture) }
    },
  }
}

/** The first of the places `origin`, `origin + step`, … that is at `from` or right before it */
function getFirst(origin: number, from: number, step: number) {
  return origin + Math.floor((from - origin) / step) * step
}
