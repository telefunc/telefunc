// What the server and the browser both know: the shape of a game, and how a drawing builds up.
export { CANVAS, COLORS, SIZES, COMPUTER, NEW_GAME, addMark, visibleShapes }
export type { GameState, Phase, Player, Line, Message, Secret, CatchUp, Picture, Pen, Answers }

import type { Mark, Shape } from './server/messages'

const CANVAS = { width: 800, height: 600 }
const COLORS = [
  { name: 'Black', value: '#1b1d21' },
  { name: 'Gray', value: '#8b929c' },
  { name: 'White', value: '#ffffff' },
  { name: 'Brown', value: '#8a5a3b' },
  { name: 'Red', value: '#e03a3e' },
  { name: 'Orange', value: '#f58220' },
  { name: 'Yellow', value: '#ffcf33' },
  { name: 'Green', value: '#3aa655' },
  { name: 'Sky', value: '#4cc3e8' },
  { name: 'Blue', value: '#2f62d9' },
  { name: 'Violet', value: '#8451c4' },
  { name: 'Pink', value: '#f390b5' },
]
const SIZES = [4, 9, 18, 36]
/** The id of the player that fills in while you are alone. */
const COMPUTER = 'computer'

/** A turn is `choosing` a word, `drawing` it and its `reveal`. `paused` is when nobody plays along. */
type Phase = 'choosing' | 'drawing' | 'reveal' | 'podium' | 'paused'

/** `gain` is what this turn brought: more than 0 once the player guessed the word. */
type Player = { id: string; name: string; color: string; score: number; gain: number }

/** The host's `meta`: what everyone may see. */
type GameState = {
  phase: Phase
  endsAt: number
  lasts: number
  round: number
  rounds: number
  turn: number
  artist: string
  /** The word with `_` for each hidden letter, and all of it in `reveal`. */
  hint: string
  players: readonly Player[]
  /** Who wants the next game to start. */
  ready: readonly string[]
}

const NEW_GAME: GameState = {
  phase: 'choosing',
  endsAt: 0,
  lasts: 0,
  round: 1,
  rounds: 2,
  turn: 0,
  artist: '',
  hint: '',
  players: [],
  ready: [],
}

/** A line of the chat. */
type Line = { type: 'guess' | 'solved'; turn: number; playerId: string; name: string; text: string }

/** What is published to everyone. */
type Message = { line: Line } | { mark: Mark }

/** What the server tells one player: the words to choose from, the word, or a line of those who know it. */
type Secret = { turn: number; choices: string[] } | { turn: number; word: string } | { line: Line }

/** What a page that just joined missed. */
type CatchUp = {
  playerId: string
  now: number
  turn: number
  shapes: Shape[]
  lines: Line[]
  /** The last message that `shapes` and `lines` include. */
  seq: number
  word: string
  choices: string[]
}

type Picture = { word: string; artist: string; shapes: Shape[] }

/** The artist's presence: where the pen is, also when it isn't drawing. */
type Pen = { x: number; y: number }

/** What the host answers to each request. */
type Answers = {
  catchUp: CatchUp
  guess: 'correct' | 'close' | 'wrong' | 'told'
  pictures: Picture[]
  choose: null
  rename: null
  ready: null
}

/** A line comes in pieces with the same `id`; `undo` takes back the last shape, a `clear` included. */
function addMark(shapes: Shape[], mark: Mark | Shape): void {
  if (mark.type === 'undo') {
    shapes.pop()
    return
  }
  const last = shapes.at(-1)
  if (mark.type === 'line' && last?.type === 'line' && last.id === mark.id) last.points.push(...mark.points)
  else shapes.push(structuredClone(mark))
}

/** The shapes since the last `clear`. */
function visibleShapes(shapes: Shape[]): Shape[] {
  return shapes.slice(shapes.findLastIndex((shape) => shape.type === 'clear') + 1)
}
