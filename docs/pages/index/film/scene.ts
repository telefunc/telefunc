export { BEN, MIA, people, cards, answer, bars, OPENING, getRows }
export type { Person, CardId, Order, Scene, Caret, Pointer }

import type { Point } from './places'

const BEN = 0
const MIA = 1
type Person = typeof BEN | typeof MIA
const people = ['Ben', 'Mia']

type CardId = 'search' | 'login' | 'invoices' | 'notes' | 'pricing'
const cards: { id: CardId; title: string; tag: string; text: string }[] = [
  { id: 'search', title: 'Faster search', tag: 'App', text: 'Results while you type.' },
  { id: 'login', title: 'Fix login on Safari', tag: 'Bug', text: 'It fails after an update.' },
  { id: 'invoices', title: 'Export invoices', tag: 'Billing', text: 'One file for each month.' },
  { id: 'notes', title: 'Release notes', tag: 'Docs', text: 'Version 2 is here. It took us six weeks.' },
  { id: 'pricing', title: 'Pricing page', tag: 'Website', text: 'Three plans, side by side.' },
]
/** The cards of each column, from top to bottom */
type Order = CardId[][]
const OPENING: Order = [['login', 'invoices'], ['search', 'notes'], ['pricing']]

const answer = 'Version 2 finds anything twice as fast, and you can invite your whole team by email.'.split(' ')
const bars = [0.34, 0.46, 0.4, 0.55, 0.49, 0.6, 0.52, 0.66, 0.58, 0.7, 0.62, 0.74]

type Caret = { person: Person; at: number; isBlinking: boolean }
type Pointer = { person: Person; place: Point; isDown: boolean; opacity: number }

/** Everything that one of the two people sees at a moment */
type Scene = {
  viewer: Person
  cards: Record<CardId, { place: Point; lift: number; tilt: number }>
  /** The open card, and how far it has grown into its document: from 0 to 1 */
  open: { id: CardId; progress: number }
  lines: { text: string; caret?: Caret }[]
  ai: { isPressed: boolean; opened: number; isThinking: boolean; words: number[] }
  signUps: { count: number; bump: number; today: number; opened: number }
  pointers: Pointer[]
  /** Whether a visitor uses it */
  isInHand?: boolean
}

function getRows(order: Order) {
  return order.flatMap((column, i) => column.map((id, row) => ({ id, column: i, row })))
}
