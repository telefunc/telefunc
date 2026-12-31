export { Ink }

import { getStroke } from 'perfect-freehand'
import FloodFill, { hex2RGBA, getColorAtPixel, isSameColor, setColorAtPixel } from 'q-floodfill'
import { CANVAS, COLORS, SIZES } from '../shared'
import type { Shape } from '../server/messages'

const PAPER = '#ffffff'
const PALETTE = COLORS.map(({ value }) => hex2RGBA(value))
/** Pixels per unit of the drawing: the same everywhere, so that a fill spreads the same way for everyone. */
const DENSITY = 1.5
/** How far a pixel may be from the color under the pointer to be filled too, so no seam stays at a line.
 *  Less than between any two of our colors, as painting over a color that close does nothing. */
const FILL_TOLERANCE = 60

/** A line gets thinner where the pen is fast, and evens out the shaking of a hand. */
const PEN = { thinning: 0.35, smoothing: 0.5, streamline: 0.2, simulatePressure: true, last: true }

type Point = { x: number; y: number }
type Line = Extract<Shape, { type: 'line' }>

/** Draws shapes on a canvas, all at once or a bit at a time. */
class Ink {
  private readonly context: CanvasRenderingContext2D
  /** The shapes that are done. The line on top is drawn anew as it grows, so that it has no seams. */
  private readonly paper: CanvasRenderingContext2D
  /** What is drawn: `shape` shapes, and `length` of the next one. */
  private shape = 0
  private length = 0
  /** The end of the line that is being drawn. */
  tip: Point | null = null

  constructor(canvas: HTMLCanvasElement) {
    this.context = prepare(canvas)
    this.paper = prepare(document.createElement('canvas'))
    this.wipe()
  }

  /** Starts again from an empty paper. */
  wipe(): void {
    this.shape = 0
    this.length = 0
    this.tip = null
    this.clear()
    this.show()
  }

  /** How much line there is to draw. */
  remaining(shapes: Shape[]): number {
    const lengths = shapes.slice(this.shape).map(lengthOf)
    return lengths.reduce((sum, length) => sum + length, 0) - this.length
  }

  /** Goes on where it stopped, for up to `reach` of line. */
  draw(shapes: Shape[], reach = Infinity): void {
    while (this.shape < shapes.length) {
      const shape = shapes[this.shape]
      const length = lengthOf(shape)
      const step = Math.min(length - this.length, reach)
      this.length += step
      reach -= step
      // The last line may still grow.
      const isOpen = shape.type === 'line' && this.shape === shapes.length - 1
      if (isOpen || this.length < length) {
        this.show()
        if (shape.type === 'line') this.line(this.context, shape, this.length)
        return
      }
      if (shape.type === 'clear') this.clear()
      if (shape.type === 'fill') this.fill(shape)
      if (shape.type === 'line') this.line(this.paper, shape, length)
      this.shape++
      this.length = 0
      this.show()
    }
  }

  private show(): void {
    this.context.drawImage(this.paper.canvas, 0, 0, CANVAS.width, CANVAS.height)
  }

  private clear(): void {
    this.paper.fillStyle = PAPER
    this.paper.fillRect(0, 0, CANVAS.width, CANVAS.height)
  }

  /** The first `length` of a line. */
  private line(context: CanvasRenderingContext2D, line: Line, length: number): void {
    const points = pointsUpTo(line.points, length)
    this.tip = points[points.length - 1]
    context.fillStyle = COLORS[line.color].value
    context.fill(outline(getStroke(points, { size: SIZES[line.size], ...PEN })))
  }

  /** Fills the area of one color around a point. */
  private fill({ x, y, color }: Extract<Shape, { type: 'fill' }>): void {
    const { width, height } = this.paper.canvas
    const image = this.paper.getImageData(0, 0, width, height)
    const column = Math.min(width - 1, Math.floor(x * DENSITY))
    const row = Math.min(height - 1, Math.floor(y * DENSITY))
    const filled = new Uint8Array(width * height)
    const fill = new FloodFill(image)
    fill.setColorAtPixel = (data, ink, x, y) => {
      filled[y * width + x] = 1
      setColorAtPixel(data, ink, x, y)
    }
    fill.fill(COLORS[color].value, column, row, FILL_TOLERANCE)
    if (fill.modifiedPixelsCount === 0) return

    // Cover the antialiased edge without thinning the solid stroke on repeated fills.
    for (let i = 0; i < filled.length; i++) {
      if (filled[i]) continue
      const x = i % width
      const beside = (x > 0 && filled[i - 1]) || (x < width - 1 && filled[i + 1])
      if (!beside && !filled[i - width] && !filled[i + width]) continue
      const y = Math.floor(i / width)
      const pixel = getColorAtPixel(image, x, y)
      if (PALETTE.some((ink) => isSameColor(pixel, ink))) continue
      setColorAtPixel(image, PALETTE[color], x, y)
    }
    this.paper.putImageData(image, 0, 0)
  }
}

function lengthOf(shape: Shape): number {
  if (shape.type !== 'line') return 0
  const { points } = shape
  let length = 0
  for (let i = 2; i < points.length; i += 2) {
    length += Math.hypot(points[i] - points[i - 2], points[i + 1] - points[i - 1])
  }
  return length
}

/** The points of a line within `length` from its start, and the one at its end. */
function pointsUpTo(points: number[], length: number): Point[] {
  const result: Point[] = [{ x: points[0], y: points[1] }]
  let left = length
  for (let i = 2; i < points.length && left > 0; i += 2) {
    const [x, y] = [points[i - 2], points[i - 1]]
    const step = Math.hypot(points[i] - x, points[i + 1] - y)
    const share = Math.min(1, left / (step || 1))
    result.push({ x: x + (points[i] - x) * share, y: y + (points[i + 1] - y) * share })
    left -= step
  }
  return result
}

/** A closed curve through the middles between the points. */
function outline(points: number[][]): Path2D {
  const path = new Path2D()
  points.forEach(([x, y], i) => {
    const [nextX, nextY] = points[(i + 1) % points.length]
    const middle = [(x + nextX) / 2, (y + nextY) / 2] as const
    if (i === 0) path.moveTo(...middle)
    else path.quadraticCurveTo(x, y, ...middle)
  })
  path.closePath()
  return path
}

function prepare(canvas: HTMLCanvasElement): CanvasRenderingContext2D {
  canvas.width = CANVAS.width * DENSITY
  canvas.height = CANVAS.height * DENSITY
  const context = canvas.getContext('2d')
  if (!context) throw new Error('This browser has no 2D canvas.')
  context.scale(DENSITY, DENSITY)
  return context
}
