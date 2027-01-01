export {
  HEIGHT,
  CARD_HEIGHT,
  ROWS,
  places,
  getSlot,
  inCard,
  toLength,
  toTransform,
  toPixels,
  getNearestSlot,
  keepInside,
}
export type { Point }

/** A place on a screen: a part of its width, and pixels */
type Point = { w: number; x: number; y: number }

const HEIGHT = 328
const CARD_HEIGHT = 64
const PADDING = 12
const GAP = 8
const COLUMNS = 3
/** How many cards a column has room for */
const ROWS = 3
const FIRST_ROW = 44
/** The middle of each line of the text */
const lines = [106, 133, 160]

const places = {
  lines,
  middle: { w: 0.44, x: 0, y: 226 },
  corner: { w: 0.82, x: 0, y: 58 },
  margin: { w: 0.7, x: 0, y: 92 },
  today: { w: 1, x: -40, y: 292 },
  back: { w: 0, x: 44, y: 28 },
  secondLine: { w: 0, x: 30, y: lines[1] },
  thirdLine: { w: 0, x: 30, y: lines[2] },
  /** The second sentence of the first line */
  sentence: { w: 0, x: 153, y: lines[0] },
  sentenceEnd: { w: 0, x: 314, y: lines[0] },
  ask: { w: 0, x: 118, y: 294 },
}

/** The top left corner of a card */
function getSlot(column: number, row: number): Point {
  return {
    w: column / COLUMNS,
    x: PADDING + (column * (GAP - 2 * PADDING)) / COLUMNS,
    y: FIRST_ROW + row * (CARD_HEIGHT + GAP),
  }
}

/** Where someone takes the card */
function inCard(column: number, row: number, part = 0.6): Point {
  const slot = getSlot(column + part, row)
  return { ...slot, y: slot.y + 34 }
}

function toLength(w: number, x: number) {
  return `calc(${(100 * w).toFixed(3)}cqw + ${x.toFixed(2)}px)`
}

function toTransform({ w, x, y }: Point) {
  return `translate(${toLength(w, x)}, ${y.toFixed(2)}px)`
}

function toPixels({ w, x, y }: Point, width: number) {
  return { x: w * width + x, y }
}

/** The column and row of a card whose top left corner is here */
function getNearestSlot(x: number, y: number, width: number) {
  const step = (width - 2 * PADDING + GAP) / COLUMNS
  const column = Math.min(COLUMNS - 1, Math.max(0, Math.round((x - PADDING) / step)))
  const row = Math.max(0, Math.round((y - FIRST_ROW) / (CARD_HEIGHT + GAP)))
  return { column, row }
}

/** Where a card is when someone drags it to here: all of it stays on the screen */
function keepInside(x: number, y: number, width: number) {
  const right = (2 / COLUMNS) * width + PADDING
  const bottom = HEIGHT - CARD_HEIGHT - GAP
  return { x: Math.min(right, Math.max(0, x)), y: Math.min(bottom, Math.max(GAP, y)) }
}
