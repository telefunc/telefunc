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
  if (!listener) return
  const a = from.getBoundingClientRect()
  const b = to.getBoundingClientRect()
  let fromX = a.left + a.width / 2 + window.scrollX
  let fromY = a.top + a.height / 2 + window.scrollY
  let toX = b.left + b.width / 2 + window.scrollX
  let toY = b.top + b.height / 2 + window.scrollY

  // Start and end at the middle of the two sides facing each other
  let side: number
  if (Math.abs(toX - fromX) > Math.abs(toY - fromY)) {
    const direction = Math.sign(toX - fromX)
    fromX += (direction * a.width) / 2
    toX -= (direction * b.width) / 2
    side = Math.min(a.height, b.height)
  } else {
    const direction = Math.sign(toY - fromY)
    fromY += (direction * a.height) / 2
    toY -= (direction * b.height) / 2
    side = Math.min(a.width, b.width)
  }
  const reach = Math.min(MAX_REACH, side * 0.4)
  listener({ fromX, fromY, toX, toY, reach, duration: DURATION })
}
