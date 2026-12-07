// What keeps a public board usable: bounds come from the `shield()` schemas, the 40-task cap from the insert itself.
export { assertCanWrite, assertClean }

import { Abort, getContext } from 'telefunc'
import type { TaskInput } from './board'

const WRITES_PER_WINDOW = 30
const WINDOW_MS = 60_000

/** The times of each visitor's recent writes. Per isolate: a tab's calls reach its session Durable Object. */
const recentWrites = new Map<string, number[]>()

/** Counts a write by the visitor calling, and refuses it past 30 writes in a minute. */
function assertCanWrite(): void {
  const { visitorKey } = getContext<{ visitorKey: string }>()
  const now = Date.now()
  const writes = (recentWrites.get(visitorKey) ?? []).filter((time) => time > now - WINDOW_MS)
  if (writes.length >= WRITES_PER_WINDOW) throw Abort('Slow down — too many writes. Try again in a few seconds.')
  writes.push(now)
  recentWrites.set(visitorKey, writes)
}

// spellcheck-ignore:on
const BLOCKED_WORDS = new Set([
  'arsehole',
  'asshole',
  'bastard',
  'bitch',
  'bitches',
  'bullshit',
  'chink',
  'cock',
  'cocks',
  'cunt',
  'cunts',
  'dick',
  'dickhead',
  'dyke',
  'fag',
  'faggot',
  'faggots',
  'fuck',
  'fucked',
  'fucker',
  'fuckers',
  'fucking',
  'fucks',
  'gook',
  'kike',
  'motherfucker',
  'nazi',
  'nigga',
  'niggas',
  'nigger',
  'niggers',
  'paki',
  'porn',
  'pussy',
  'retard',
  'retarded',
  'shit',
  'shits',
  'shitty',
  'slut',
  'sluts',
  'spic',
  'tranny',
  'twat',
  'wank',
  'wanker',
  'whore',
  'whores',
])
const LEET: Record<string, string> = {
  '0': 'o',
  '1': 'i',
  '3': 'e',
  '4': 'a',
  '5': 's',
  '7': 't',
  '@': 'a',
  $: 's',
}
// spellcheck-ignore:off
const LEET_CHARACTERS = /[013457@$]/g
const EXCLAMATION = /!/g
const NOT_LETTERS = /[^\p{L}]+/u
const REPEATED_LETTERS = /(\p{L})\1+/gu

/** Refuses a task with a blocked word in its text: whole words only, so that "class" and "assistant" pass. */
function assertClean({ title, description, assignee, tags }: TaskInput): void {
  for (const text of [title, description, assignee, ...tags]) {
    const normalized = text
      .normalize('NFKC')
      .toLowerCase()
      .replace(LEET_CHARACTERS, (character) => LEET[character]!)
    // Check `!` both as punctuation ("shit!") and as `i` ("sh!t", "naz!").
    for (const candidate of [normalized, normalized.replace(EXCLAMATION, 'i')]) {
      const words = candidate.split(NOT_LETTERS)
      if (words.some((word) => BLOCKED_WORDS.has(word) || BLOCKED_WORDS.has(word.replace(REPEATED_LETTERS, '$1'))))
        throw Abort("Please keep the public board clean — that text isn't allowed.")
    }
  }
}
