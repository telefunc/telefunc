export { bars, voiceDuration, words }

import { returns } from '../../../components/Picture/motion'

/** Seconds from one syllable to the next */
const BEAT = 0.27
const BARS = 29
/** A syllable is loud in every fourth bar and soft in the others: no bar jumps up more than once a second */
const PITCHES = 4

/** How loud each syllable of a word is: 0 is a pause */
type Speech = [word: string, syllables: number[]][]
type Syllable = { at: number; loud: number }

const question = say(0.6, [
  ['Book', [1]],
  ['a', [0.6]],
  ['table', [1, 0.7]],
  ['for', [0.6]],
  ['two', [1]],
])
const answer = say(question.end + 0.2, [
  ['Done.', [1, 0]],
  ['Seven', [1, 0.6]],
  ['o’clock.', [0.6, 1]],
])
const words = { question: question.words, answer: answer.words }
const syllables = [...question.syllables, ...answer.syllables]
const voiceDuration = answer.end + 0.5

function say(start: number, speech: Speech) {
  const syllables: Syllable[] = []
  const words = []
  for (const [word, sounds] of speech) {
    const at = start + syllables.length * BEAT
    words.push({ word, enter: (time: number) => ({ opacity: returns(time, at) }) })
    for (const [i, loud] of sounds.entries()) syllables.push({ at: at + i * BEAT, loud })
  }
  return { start, end: start + syllables.length * BEAT, words, syllables }
}

const bars = Array.from({ length: BARS }, (_, i) => {
  const middle = (BARS - 1) / 2
  const side = Math.abs(i - middle) / middle
  // A sound starts in the middle and runs to both sides
  const delay = 0.12 * side
  const size = (1 - 0.8 * side * side) * (0.5 + (0.5 * ((i * 11) % BARS)) / BARS)
  const pitch = ((i * 8) % BARS) % PITCHES

  function height(time: number) {
    let sound = 0
    for (const [index, { at, loud }] of syllables.entries()) {
      const seconds = time - delay - at - 0.14
      sound += 0.19 * loud * swell(seconds / 0.34)
      if (index % PITCHES === pitch) sound += 0.66 * loud * swell(seconds / 0.17)
    }
    return { transform: `scaleY(${(0.8 + size * (2.6 + 16.5 * sound)).toFixed(2)})` }
  }
  return {
    x: (i - middle) * 8,
    height,
    answers: (time: number) => ({ opacity: returns(time - delay, answer.start) }),
  }
})

/** It grows and fades away, and is loudest at 0 */
function swell(time: number) {
  return Math.exp(-time * time)
}
