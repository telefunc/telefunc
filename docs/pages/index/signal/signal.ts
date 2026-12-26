export { sendSignal }
export { subscribe }
export type { Signal }

/** A pulse that crosses the background, in page coordinates */
type Signal = {
  fromX: number
  fromY: number
  toX: number
  toY: number
  /** How far the light reaches to each side */
  reach: number
  duration: number
}
type Point = { x: number; y: number }

const DURATION = 1100
const MAX_REACH = 150

let listener: ((signal: Signal) => void) | null = null

function subscribe(onSignal: (signal: Signal) => void) {
  listener = onSignal
  return () => {
    listener = null
  }
}

/** Sends a pulse from one element to the other */
function sendSignal(from: Element, to: Element) {
  const start = getEdge(from, to)
  const end = getEdge(to, from)
  const reach = Math.min(MAX_REACH, getSide(from, to) * 0.4, getSide(to, from) * 0.4)
  listener?.({ fromX: start.x, fromY: start.y, toX: end.x, toY: end.y, reach, duration: DURATION })
}

/** The middle of the side that faces the other element */
function getEdge(element: Element, other: Element) {
  const own = element.getBoundingClientRect()
  const center = getCenter(element)
  const toward = getCenter(other)
  if (isBeside(center, toward)) return { x: center.x + (Math.sign(toward.x - center.x) * own.width) / 2, y: center.y }
  return { x: center.x, y: center.y + (Math.sign(toward.y - center.y) * own.height) / 2 }
}

function getCenter(element: Element) {
  const { left, top, width, height } = element.getBoundingClientRect()
  return { x: left + width / 2 + window.scrollX, y: top + height / 2 + window.scrollY }
}

/** How long the side is that faces the other element */
function getSide(element: Element, other: Element) {
  const { width, height } = element.getBoundingClientRect()
  if (isBeside(getCenter(element), getCenter(other))) return height
  return width
}

function isBeside(a: Point, b: Point) {
  return Math.abs(b.x - a.x) > Math.abs(b.y - a.y)
}
