export { LOAD, POINT, SHARE, TALK, MERGE, MERGED, DRAW, CONNECT, duration, lit, travel, talking, running }
export type { System, Stop }

import { pulse, translate } from '../../../../components/Picture/motion'
import { glide } from '../../../index/film/time'

/** The board opens */
const LOAD = 1
/** Two people point at it */
const POINT = 2.1
/** Each of them moves a shape */
const SHARE = 3.4
/** Mia talks */
const TALK = 4.8
/** The five systems go to one place */
const MERGE = 6.2
/** They have met, and are one function */
const MERGED = MERGE + 1
/** Mia moves the note away, and Ben draws a lake there */
const DRAW = 8.5
/** Ben draws the way from the lake to lunch */
const CONNECT = 11.2

/** How long a wave takes to run through the arrows. The picture lasts ten of them, so its end meets its start. */
const WAVE = 1.4
const duration = 10 * WAVE

type System = 'API' | 'Pointers' | 'Sync' | 'Voice' | 'Redis'
type Step = { start: number; end: number; systems: System[] }

/** Which systems do what happens on the page */
const steps: Step[] = [
  { start: LOAD - 0.35, end: LOAD + 0.5, systems: ['API'] },
  { start: LOAD - 0.1, end: LOAD + 0.5, systems: ['Redis'] },
  { start: POINT - 0.1, end: POINT + 0.9, systems: ['Pointers'] },
  { start: POINT + 0.25, end: POINT + 0.9, systems: ['Redis'] },
  { start: SHARE - 0.1, end: SHARE + 1, systems: ['Sync'] },
  { start: SHARE + 0.25, end: SHARE + 1, systems: ['Redis'] },
  { start: TALK - 0.15, end: MERGE - 0.5, systems: ['Voice'] },
  { start: MERGE - 0.2, end: MERGE + 0.75, systems: ['API', 'Pointers', 'Sync', 'Voice', 'Redis'] },
]

function lit(system: System, time: number) {
  let light = 0
  for (const { start, end, systems } of steps) {
    if (systems.includes(system)) light += pulse(time, start, end)
  }
  return light
}

type Stop = { at: number; x: number; y: number }

/** From stop to stop. It goes back to the first one while nobody sees it. */
function travel(time: number, stops: Stop[], seconds = 0.95) {
  let { x, y } = stops[0]
  for (const [i, stop] of stops.entries()) {
    if (i === 0) continue
    const before = stops[i - 1]
    const way = 1 - glide((time - 0.5) / 0.05) + glide((time - stop.at) / seconds)
    x += (stop.x - before.x) * way
    y += (stop.y - before.y) * way
  }
  return translate(x, y)
}

/** How loud Mia is: her sentences are a little apart, and the last one ends before the picture does */
function talking(time: number) {
  const voice = glide((time - TALK) / 0.3) - glide((time - duration + 0.8) / 0.5)
  return voice * (0.66 - 0.34 * Math.cos((time - TALK) * 2.6))
}

/** A wave that runs through the three arrows, again and again */
function running(index: number) {
  return (time: number) => ({ opacity: 0.5 + 0.5 * Math.cos(2 * Math.PI * (time / WAVE - index * 0.13)) })
}
