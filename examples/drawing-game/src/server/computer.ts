// The player that fills in while you are alone: it draws doodles that people drew for Google's Quick, Draw!,
// and it guesses yours by its lines, without knowing the word.
export { doodle, recognize }

import { CANVAS } from '../shared'
import { DOODLE_WORDS } from './words'
import doodles from './doodles.json'
import guesser from './guesser.json'
import type { Shape } from './messages'

type Stroke = Extract<Shape, { type: 'line' }>

const SCALE = 1.9
/** The distance between two points of a doodle, and how many of them one step draws. */
const SPACING = 12
const POINTS_PER_STEP = 2

/** A doodle of `word`, cut into the steps in which to draw it. */
function doodle(word: string): Stroke[] {
  // A doodle is one text: lines apart by spaces, and the x and y of a line's points by commas.
  const all: Record<string, string[]> = doodles
  const text = all[word][Math.floor(Math.random() * all[word].length)]
  const drawing = text.split(' ').map((stroke) => stroke.split(',').map(Number))
  const { left, top, width, height } = bounds(drawing)
  const x0 = (CANVAS.width - width * SCALE) / 2 - left * SCALE
  const y0 = (CANVAS.height - height * SCALE) / 2 - top * SCALE
  return drawing.flatMap((stroke, id) => {
    const placed = stroke.map((value, i) => Math.round(value * SCALE + [x0, y0][i % 2]))
    return chunks(spread(placed, SPACING), POINTS_PER_STEP * 2).map(
      (points): Stroke => ({ type: 'line', id, color: 0, size: 1, points }),
    )
  })
}

/** The same line with a point at least every `spacing`. */
function spread(points: number[], spacing: number): number[] {
  const result = points.slice(0, 2)
  for (let i = 2; i < points.length; i += 2) {
    const [ax, ay, bx, by] = points.slice(i - 2, i + 2)
    const steps = Math.max(1, Math.ceil(Math.hypot(bx - ax, by - ay) / spacing))
    for (let step = 1; step <= steps; step++) {
      result.push(Math.round(ax + ((bx - ax) * step) / steps), Math.round(ay + ((by - ay) * step) / steps))
    }
  }
  return result
}

// One row per word: how much ink in each cell of a grid over the drawing speaks for it, then a constant.
// Fitted to 900 doodles of each word (softmax regression).
const GRID = 12
const weights = new Int8Array(Uint8Array.from(atob(guesser.weights), (char) => char.charCodeAt(0)).buffer)

/** The words the computer knows, the likeliest first. */
function recognize(shapes: Shape[]): string[] {
  const inked = inkedCells(shapes)
  const scores = DOODLE_WORDS.map((word, i) => {
    const row = weights.subarray(i * (GRID * GRID + 1), (i + 1) * (GRID * GRID + 1))
    let score = row[GRID * GRID]
    for (const cell of inked) score += row[cell]
    return { word, score }
  })
  return scores.sort((a, b) => b.score - a.score).map(({ word }) => word)
}

function inkedCells(shapes: Shape[]): Set<number> {
  const lines = shapes.filter((shape) => shape.type === 'line').map((shape) => shape.points)
  const { left, top, width, height } = bounds(lines)
  const size = Math.max(width, height, 1)
  const cell = (value: number, start: number, length: number) =>
    Math.round(((value - start + (size - length) / 2) / size) * (GRID - 1))
  const inked = new Set<number>()
  for (const line of lines) {
    const points = spread(line, size / GRID / 2)
    for (let i = 0; i < points.length; i += 2) {
      inked.add(cell(points[i + 1], top, height) * GRID + cell(points[i], left, width))
    }
  }
  return inked
}

function bounds(lines: number[][]) {
  const box = { left: Infinity, top: Infinity, right: 0, bottom: 0 }
  for (const line of lines) {
    for (let i = 0; i < line.length; i += 2) {
      box.left = Math.min(box.left, line[i])
      box.right = Math.max(box.right, line[i])
      box.top = Math.min(box.top, line[i + 1])
      box.bottom = Math.max(box.bottom, line[i + 1])
    }
  }
  return { left: box.left, top: box.top, width: box.right - box.left, height: box.bottom - box.top }
}

function chunks<T>(list: T[], size: number): T[][] {
  const result: T[][] = []
  for (let i = 0; i < list.length; i += size) result.push(list.slice(i, i + size))
  return result
}
