export { HEIGHT, CARD_HEIGHT, places, getSlot, inCard, toLength, toTransform, toPixels, getNearestSlot }
export type { Point }

/** A place on a screen: a part of its width, and pixels */
type Point = { w: number; x: number; y: number }

const HEIGHT = 384
const CARD_HEIGHT = 74
const PADDING = 12
const GAP = 8
const COLUMNS = 3
const FIRST_ROW = 48
const lines = [116, 154, 192]

const places = {
  lines,
  middle: { w: 0.44, x: 0, y: 262 },
  corner: { w: 0.86, x: 0, y: 262 },
  aside: { w: 0.62, x: 0, y: 118 },
  margin: { w: 0.7, x: 0, y: 92 },
  back: { w: 0, x: 44, y: 28 },
  secondLine: { w: 0, x: 116, y: lines[1] + 12 },
  thirdLine: { w: 0, x: 148, y: lines[2] + 14 },
  ask: { w: 0, x: 118, y: 344 },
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
  return { ...slot, y: slot.y + 38 }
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
