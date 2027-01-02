export { getGap, getScreens, getWaves }
export type { Moment, Signal }

import { smooth } from '../time'
import type { Box } from './boxes'
import { type Wave, WAVE_SECONDS } from './light'

/** How softly the arrows end beside the way between the screens */
const EDGE = 40

type Moment = { time: number; signals: Signal[] }
/** What a screen sent at a time in seconds, on its way to the other one. It starts this far above their `bottom`. */
type Signal = { at: number; from: 0 | 1; bottom: number; reach: number; isHead: boolean }

/** The two screens of a picture */
function getScreens(picture: Element): Box[] {
  return [...picture.querySelectorAll('.screen')].map((screen) => screen.getBoundingClientRect())
}

/** The place between the screens, which are beside or above each other */
function getGap([first, second]: Box[]): { box: Box; getEdge(x: number, y: number): number } {
  const fade = (from: number, to: number, at: number) => smooth(from, from + EDGE, at) * (1 - smooth(to - EDGE, to, at))
  if (second.left > first.right) {
    const { top, bottom } = first
    const box = { left: first.right, top, right: second.left, bottom }
    return { box, getEdge: (_x, y) => fade(top, bottom, y) }
  }
  const { left, right } = first
  const box = { left, top: first.bottom, right, bottom: second.top }
  return { box, getEdge: (x) => fade(left, right, x) }
}

/** What is on its way between the screens */
function getWaves({ time, signals }: Moment, [first, second]: Box[]): Wave[] {
  if (!second) return []
  return signals
    .filter(({ at }) => time >= at && time < at + WAVE_SECONDS)
    .map((signal) => getWave(signal, time - signal.at, first, second))
}

/** The way of a change from one screen to the other */
function getWave({ from, bottom, reach, isHead }: Signal, seconds: number, first: Box, second: Box): Wave {
  const back = 1 - 2 * from
  const wave = { from, reach, isHead, seconds }
  if (second.left > first.right) {
    const x = [first.right, second.left][from]
    return { ...wave, x, y: first.bottom - bottom, dx: back, dy: 0, length: second.left - first.right }
  }
  const x = (first.left + first.right) / 2
  return { ...wave, x, y: [first.bottom, second.top][from], dx: 0, dy: back, length: second.top - first.bottom }
}
