export { DOODLE_WORDS, pickWords, hide, judge, newName }
export type { Verdict }

import { distance } from 'fastest-levenshtein'
import doodles from './doodles.json'

/** The words the computer can draw and recognize. */
const DOODLE_WORDS = Object.keys(doodles)

/** More words, for when people draw for each other. */
const MORE_WORDS = [
  'anchor astronaut balloon basketball beach bowling brain broom camel campfire cheese compass',
  'cookie cow dinosaur dragon drum egg feather fire fountain ghost grapes hammer hedgehog horse',
  'igloo jellyfish kangaroo kite lighthouse lion lobster magnet mermaid monkey moon motorbike nest',
  'panda parachute peacock piano pirate popcorn present robot rocket rose sandwich shark skeleton',
  'squirrel swan teapot telescope tiger tractor treasure turtle unicorn vampire volcano waterfall',
  'watermelon whistle witch wizard zebra',
].flatMap((row) => row.split(' '))

const NAMES = [
  'Biscuit Pickle Mango Waffle Pepper Noodle Olive Pretzel Maple Truffle Radish Muffin Ginger',
  'Cocoa Peanut Basil Clover Nugget Toffee Turnip Sesame Dumpling Nacho Papaya',
].flatMap((row) => row.split(' '))

/** `close` also when the word is part of the guess: nobody else gets to read it. */
type Verdict = 'correct' | 'close' | 'wrong'

function pickWords(count: number, { used, alone }: { used: ReadonlySet<string>; alone: boolean }): string[] {
  const words = [...DOODLE_WORDS]
  if (!alone) words.push(...MORE_WORDS)
  const fresh = words.filter((word) => !used.has(word))
  return shuffle(fresh).slice(0, count)
}

function newName(taken: string[]): string {
  const free = NAMES.filter((name) => !taken.includes(name))
  return shuffle(free)[0] ?? `Player ${taken.length + 1}`
}

/** The word with `_` for each letter, except the `shown` of them given away. */
function hide(word: string, shown: number): string {
  const places = [...word].map((_, i) => i).filter((i) => isLetter(word[i]))
  // Every third letter from the second on, the last ones first: a word's start says the most.
  const given = places.filter((_, nth) => nth % 3 === 1).slice(-shown || places.length)
  return [...word].map((letter, i) => hiddenLetter(letter, given.includes(i))).join('')
}

function hiddenLetter(letter: string, isGiven: boolean): string {
  if (isGiven || !isLetter(letter)) return letter
  return '_'
}

function judge(guess: string, word: string): Verdict {
  const [said, wanted] = [plain(guess), plain(word)]
  if (said === wanted) return 'correct'
  if (said.includes(wanted)) return 'close'
  let slips = 0
  if (wanted.length >= 4) slips = 1
  if (wanted.length >= 7) slips = 2
  if (distance(said, wanted) <= slips) return 'close'
  return 'wrong'
}

/** Only its letters, without accents or case. */
function plain(text: string): string {
  return text
    .normalize('NFD')
    .toLowerCase()
    .replace(/[^a-z]/g, '')
}

function isLetter(letter: string): boolean {
  return /[a-z]/i.test(letter)
}

function shuffle<T>(list: T[]): T[] {
  return list
    .map((item) => ({ item, at: Math.random() }))
    .sort((a, b) => a.at - b.at)
    .map(({ item }) => item)
}
