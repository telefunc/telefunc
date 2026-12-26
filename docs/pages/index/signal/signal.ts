export { sendSignal }
export { subscribe }
export type { Signal }

/** A pulse that crosses the background, in page coordinates */
type Signal = { fromX: number; fromY: number; toX: number; toY: number; duration: number }

const DURATION = 620

let listener: ((signal: Signal) => void) | null = null

function subscribe(onSignal: (signal: Signal) => void) {
  listener = onSignal
  return () => {
    listener = null
  }
}

/** Sends a pulse from one element to the other, and resolves when it arrives */
function sendSignal(from: Element, to: Element): Promise<void> {
  const start = getEdge(from, to)
  const end = getEdge(to, from)
  listener?.({ fromX: start.x, fromY: start.y, toX: end.x, toY: end.y, duration: DURATION })
  return new Promise((resolve) => setTimeout(resolve, DURATION))
}

/** The middle of the side that faces the other element */
function getEdge(element: Element, other: Element) {
  const own = element.getBoundingClientRect()
  const center = getCenter(element)
  const toward = getCenter(other)
  const isBeside = Math.abs(toward.x - center.x) > Math.abs(toward.y - center.y)
  if (isBeside) return { x: center.x + (Math.sign(toward.x - center.x) * own.width) / 2, y: center.y }
  return { x: center.x, y: center.y + (Math.sign(toward.y - center.y) * own.height) / 2 }
}

function getCenter(element: Element) {
  const { left, top, width, height } = element.getBoundingClientRect()
  return { x: left + width / 2 + window.scrollX, y: top + height / 2 + window.scrollY }
}
