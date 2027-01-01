export { createInk }
export type { Ink }

/** How many colors there are from ink to light */
const COLORS = 17
/** The side of an arrow's stamp */
const SIZE = 18

/** What the arrows of one part of the page are drawn with */
type Ink = {
  alpha: number
  lightAlpha: number
  /** The light that a wave of arrows travels in */
  glow: string
  /** Draws an arrow around the origin. `color` is from 0, the ink, to 1, the light. */
  stamp(pen: CanvasRenderingContext2D, color: number): void
}

/** The colors are in the CSS of the element. */
function createInk(element: Element, scale: number): Ink {
  const css = getComputedStyle(element)
  const stamps = createStamps(1.5 * scale, css.getPropertyValue('--arrow'), css.getPropertyValue('--arrow-light'))
  const side = stamps.height
  const stamp = (pen: CanvasRenderingContext2D, color: number) => {
    const place = Math.round(color * (COLORS - 1)) * side
    pen.drawImage(stamps, place, 0, side, side, -SIZE / 2, -SIZE / 2, SIZE, SIZE)
  }
  return {
    alpha: Number(css.getPropertyValue('--arrow-alpha')),
    lightAlpha: Number(css.getPropertyValue('--arrow-light-alpha')),
    glow: css.getPropertyValue('--arrow-glow'),
    stamp,
  }
}

/** The arrow in each color, side by side: a graphics card copies pictures much faster than it draws lines. */
function createStamps(scale: number, ink: string, light: string) {
  const side = Math.ceil(SIZE * scale)
  const canvas = new OffscreenCanvas(side * COLORS, side)
  const pen = getPen(canvas)
  pen.scale(side / SIZE, side / SIZE)
  pen.lineWidth = 2.1
  pen.lineCap = 'round'
  pen.lineJoin = 'round'
  for (let i = 0; i < COLORS; i++) {
    pen.strokeStyle = `color-mix(in srgb, ${light} ${(100 * i) / (COLORS - 1)}%, ${ink})`
    pen.stroke(new Path2D('M6.1 3.7 11.9 9 6.1 14.3'))
    pen.translate(SIZE, 0)
  }
  // An image is drawn faster than a canvas.
  return canvas.transferToImageBitmap()
}

function getPen(canvas: OffscreenCanvas) {
  const pen = canvas.getContext('2d')
  if (!pen) throw new Error('This browser has no 2D canvas.')
  return pen
}
