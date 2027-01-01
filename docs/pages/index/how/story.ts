export { DURATION, EXAMPLES, STILL, CALL, TRAVEL, tasks, words, members, messages, joined, getScene, glow, enter }
export type { Scene }

import type { Signal } from '../arrows/picture'
import { glide, spring } from '../film/time'
import { burst, space, spark } from '../film/trail'

/** How long an example is there, in seconds */
const DURATION = 6.6
const CHANGE = 0.3
const CALL = 0.8
/** The front of the wave reaches the opposite screen before the trail fades. */
const TRAVEL = 0.2
const STILL = 5.9

const tasks = [
  { title: 'Faster search', added: -1, done: true, at: 1.8 },
  { title: 'Team invites', added: -1, done: true, at: 2.24 },
  { title: 'Release notes', added: 3.7, done: false, at: 4.35 },
]
const words = ['Search', 'is', 'now', 'twice', 'as', 'fast.'].map((text, i) => ({ text, at: 1.8 + i * 0.52 }))
const members = ['Leo', 'Mia', 'Ben']
const joined = 1.65
const messages = [
  { from: 'Mia', text: 'Ready to ship?', at: 2.95 },
  { from: 'Ben', text: 'Ship it!', at: 4.6 },
]

function answer(at: number, y: number): Signal {
  return spark(at, 1, { w: 0.5, x: 0, y }, 1)
}

const call = burst(CALL, 0, { w: 0.5, x: 0, y: 48 })
const examples = [
  { name: 'onLoad', signals: [call, ...tasks.map(({ at }, i) => answer(at, 154 + i * 44))].map(space()) },
  { name: 'onNews', signals: [call, ...words.map(({ at }) => answer(at, 198))].map(space()) },
  {
    name: 'onChat',
    signals: [call, answer(joined, 154), ...messages.map(({ at }, i) => answer(at, 198 + i * 44))].map(space()),
  },
]
const EXAMPLES = examples.length

type Scene = ReturnType<typeof getScene>

/** Change the snippet halfway through the fade, keeping the shared code in place. */
function getScene(time: number, duration: number) {
  const index = Math.floor((time + CHANGE) / duration)
  const { name, signals } = examples[index % examples.length]
  const local = time - index * duration
  const title = transition(local - duration, local, 0.16)
  const change = transition(local - duration, local, CHANGE)
  return { name, time: local, signals, change, title }
}

/** @param left Below 0 until the example is over */
function transition(left: number, time: number, duration: number) {
  const incoming = glide((time + CHANGE) / duration)
  const outgoing = glide((left + CHANGE + duration) / duration)
  const opacity = incoming - outgoing
  const transform = `translateY(${6 * (1 - incoming - outgoing)}px)`
  return { opacity, transform }
}

function glow(time: number, start: number, end: number) {
  return glide((time - start) / 0.18) - glide((time - end) / 0.42)
}

function enter(time: number) {
  const opacity = spring(time, 15)
  return { opacity, transform: `translateY(${8 * (1 - opacity)}px)` }
}
