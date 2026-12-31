export { getScreens, getWaves }
export type { Box, Moment, Signal }

import type { Point } from '../film/places'
import { lerp } from '../film/time'
import { type Wave, WAVE_SECONDS } from './light'

/** The name above a screen */
const BAR = 40

type Moment = { time: number; signals: Signal[] }
/** What someone did at a time in seconds, on its way to the other screen */
type Signal = { at: number; from: 0 | 1; place: Point; strength: number; reach: number; isHead: boolean }
type Box = { left: number; top: number; right: number; bottom: number }
type Screen = Box & { scale: number }

/** The two screens of a picture */
function getScreens(picture: Element): Screen[] {
  return [...picture.querySelectorAll('.screen')].map((screen) => {
    const { left, top, right, bottom } = screen.getBoundingClientRect()
    return { left, top, right, bottom, scale: (right - left) / screen.clientWidth }
  })
}

/** What is on its way between the screens */
function getWaves({ time, signals }: Moment, [first, second]: Screen[]): Wave[] {
  if (!second) return []
  return signals
    .filter(({ at }) => time >= at && time < at + WAVE_SECONDS)
    .map((signal) => getWave(signal, time - signal.at, first, second))
}

/** The way of a change from one screen to the other, which are beside or above each other */
function getWave(
  { from, place, strength, reach, isHead }: Signal,
  seconds: number,
  first: Screen,
  second: Screen,
): Wave {
  const back = 1 - 2 * from
  const wave = { from, strength, reach, isHead, seconds }
  if (second.left > first.right) {
    const y = first.top + (BAR + place.y) * first.scale
    const x = [first.right, second.left][from]
    return { ...wave, x, y, dx: back, dy: 0, length: second.left - first.right }
  }
  const x = lerp(first.left, first.right, place.w) + place.x * first.scale
  const y = [first.bottom, second.top][from]
  return { ...wave, x, y, dx: 0, dy: back, length: second.top - first.bottom }
}
