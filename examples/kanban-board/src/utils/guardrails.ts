// What keeps a public board usable, next to the bounds in the `shield()` schemas and the 40-task cap.
export { assertCanWrite, assertClean }

import { Abort, getContext } from 'telefunc'

const WRITES_PER_WINDOW = 30
const WINDOW_MS = 60_000
const RECENT_WRITES_KEY = Symbol.for('example-kanban-board/recentWrites')

/** Recent write timestamps per visitor in insertion order (per Worker isolate). */
function getRecentWrites(): Map<string, number[]> {
  const g = globalThis as Record<symbol, Map<string, number[]> | undefined>
  return (g[RECENT_WRITES_KEY] ??= new Map<string, number[]>())
}

/** Counts a write by the visitor calling, and refuses it past 30 writes in a minute. */
function assertCanWrite(): void {
  const recentWrites = getRecentWrites()
  const { visitorKey } = getContext<{ visitorKey: string }>()
  const now = Date.now()
  const writes = (recentWrites.get(visitorKey) ?? []).filter((time) => time > now - WINDOW_MS)
  if (writes.length >= WRITES_PER_WINDOW) throw Abort('Slow down — too many writes. Try again in a few seconds.')
  writes.push(now)
  recentWrites.delete(visitorKey)
  recentWrites.set(visitorKey, writes)
  // Forget the visitors who wrote last over a minute ago: they are at the start.
  for (const [key, times] of recentWrites) {
    if (times[times.length - 1] > now - WINDOW_MS) break
    recentWrites.delete(key)
  }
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
const NOT_WORD = /[^\p{L}!]+/u
const REPEATED_LETTERS = /(\p{L})\1+/gu

/** Refuses a task with a blocked word in its text: whole words only, so that "class" and "assistant" pass. */
function assertClean({
  title,
  description,
  assignee,
  tags,
}: {
  title: string
  description: string
  assignee: string
  tags: readonly string[]
}): void {
  for (const text of [title, description, assignee, ...tags]) {
    const normalized = text
      .normalize('NFKC')
      .toLowerCase()
      .replace(LEET_CHARACTERS, (character) => LEET[character])
    for (const word of normalized.split(NOT_WORD)) {
      // `!` can separate words or stand in for `i` ("shit!", "sh!t", "sh!t!you"): check contiguous `!`-split runs joined by `i`.
      const parts = word.split('!')
      for (let i = 0; i < parts.length; i++) {
        for (let j = i + 1; j <= Math.min(parts.length, i + 4); j++) {
          if (isBlocked(parts.slice(i, j).join('i')))
            throw Abort("Please keep the public board clean — that text isn't allowed.")
        }
      }
    }
  }
}

function isBlocked(word: string): boolean {
  return BLOCKED_WORDS.has(word) || BLOCKED_WORDS.has(word.replace(REPEATED_LETTERS, '$1'))
}
