export { translate, pulse, signal, appear, returns, moves }
export type { Motion }

import { glide } from '../../pages/index/film/time'

type Motion = (time: number) => { transform?: string; opacity?: number }

function translate(x: number, y: number) {
  return `translate(${x}px, ${y}px)`
}

function pulse(time: number, start: number, end: number) {
  return glide((time - start) / 0.3) - glide((time - end) / 0.48)
}

function signal(start: number, end: number, index: number): Motion {
  return (time) => ({ opacity: pulse(time - index * 0.1, start, end) })
}

function appear(opacity: number) {
  return { opacity, transform: `scale(${0.72 + 0.28 * opacity})` }
}

/** How far something has come that leaves `at` its moment. It goes back to its start while nobody sees it. */
function moves(time: number, at: number) {
  return 1 - glide((time - 0.5) / 0.05) + glide((time - at) / 0.95)
}

/** There on the first frame, gone right after it, and back `at` its moment */
function returns(time: number, at: number) {
  return 1 - glide(time / 0.5) + glide((time - at) / 0.45)
}
