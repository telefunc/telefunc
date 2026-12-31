export { createSwell }
export type { Swell }

import { clamp, smooth } from '../film/time'
import type { Beam } from './light'

/** A sweep of light behind the headline, and in it the logo's three arrowheads, to both sides */
type Swell = {
  isOver(now: number): boolean
  /** The light on an arrow */
  getBeam(x: number, y: number, now: number): Beam
  /** The light behind the arrows. It is soft, so a small picture is enough. */
  drawGlow(context: CanvasRenderingContext2D, color: string, now: number): void
}

const SECONDS = 1.9
/** How far an arrowhead's arms stay behind its tip, as in the logo */
const SLOPE = 0.62
const HEADS = [1, 0.65, 0.35]
const HEAD_GAP = 140
/** How long the light behind the tip is */
const TAIL = 460
/** How soft its front is */
const FRONT = 130
/** How many pixels of the page one of the light's has */
const GLOW_SIZE = 8

/** It starts at the middle of the hero's lower edge, where the film hides it. */
function createSwell(hero: Element): Swell {
  const start = performance.now()
  const { left, width, bottom, height } = hero.getBoundingClientRect()
  const [x, y] = [left + width / 2, bottom]
  const reach = Math.max(innerWidth / 2, 400)
  const getAge = (now: number) => (now - start) / SECONDS / 1000
  // It answers at once, and slows down on its way.
  const getTip = (now: number) => Math.sin((clamp(getAge(now)) * Math.PI) / 2) * (reach + 2 * HEAD_GAP + TAIL)

  const canvas = new OffscreenCanvas(Math.ceil(innerWidth / GLOW_SIZE), Math.ceil(bottom / GLOW_SIZE))
  const pen = canvas.getContext('2d')
  const drawGlow = (context: CanvasRenderingContext2D, color: string, now: number) => {
    if (!pen) return
    const tip = getTip(now)
    const normal = 1 + SLOPE ** 2
    pen.resetTransform()
    pen.clearRect(0, 0, canvas.width, canvas.height)
    pen.scale(1 / GLOW_SIZE, 1 / GLOW_SIZE)
    pen.translate(x, y)
    pen.globalCompositeOperation = 'source-over'
    for (const way of [-1, 1]) {
      const [dx, dy] = [way / normal, -SLOPE / normal]
      const band = pen.createLinearGradient(
        dx * (tip - TAIL),
        dy * (tip - TAIL),
        dx * (tip + FRONT),
        dy * (tip + FRONT),
      )
      band.addColorStop(0, 'transparent')
      band.addColorStop(TAIL / (TAIL + FRONT), '#000')
      band.addColorStop(1, 'transparent')
      pen.fillStyle = band
      pen.fillRect(0, 0, way * innerWidth, -y)
    }
    // Only near the place it comes from
    pen.globalCompositeOperation = 'source-in'
    pen.scale(reach, height)
    const near = pen.createRadialGradient(0, 0, 0, 0, 0, 1)
    near.addColorStop(0.3, '#000')
    near.addColorStop(0.62, 'rgb(0 0 0 / 50%)')
    near.addColorStop(1, 'transparent')
    pen.fillStyle = near
    pen.fillRect(-9, -9, 18, 18)
    pen.fillStyle = color
    pen.fillRect(-9, -9, 18, 18)
    context.drawImage(canvas, 0, 0, canvas.width * GLOW_SIZE, canvas.height * GLOW_SIZE)
  }

  return {
    isOver: (now) => getAge(now) > 1,
    getBeam(arrowX, arrowY, now) {
      const [dx, dy] = [arrowX - x, arrowY - y]
      const behind = getTip(now) - Math.abs(dx) - SLOPE * Math.abs(dy)
      let strength = 0
      for (const [i, head] of HEADS.entries()) {
        const inHead = behind - HEAD_GAP * i
        strength = Math.max(strength, head * smooth(0, 24, inHead) * (1 - smooth(40, 100, inHead)))
      }
      // The arrows to its left point left while they are lit.
      let way = 1
      if (dx < 0) way = -1
      return { strength: strength * (1 - smooth(0.3, 1, Math.hypot(dx / reach, dy / height))), dx: way, dy: 0 }
    },
    drawGlow,
  }
}
