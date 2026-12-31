export { BEN, MIA, people, cards, ANSWER, bars, OPENING, getRows, getSlotOf }
export type { Person, CardId, Order, Scene, Caret, Pointer }

import type { Point } from './places'

const BEN = 0
const MIA = 1
type Person = typeof BEN | typeof MIA
const people = ['Ben', 'Mia']

type CardId = 'search' | 'login' | 'invoices' | 'notes' | 'pricing'
const cards: { id: CardId; title: string; color: string; text: string }[] = [
  { id: 'search', title: 'Faster search', color: '#3d86f5', text: 'Results while you type.' },
  { id: 'login', title: 'Fix login', color: '#e5484d', text: 'It fails after an update.' },
  { id: 'invoices', title: 'Export invoices', color: '#2fa36b', text: 'One file for each month.' },
  { id: 'notes', title: 'Release notes', color: '#f7e018', text: 'Version 2 is here. It took us six weeks.' },
  { id: 'pricing', title: 'Pricing page', color: '#8e6cf0', text: 'Three plans, side by side.' },
]
/** The cards of each column, from top to bottom */
type Order = CardId[][]
const OPENING: Order = [['login', 'invoices'], ['search', 'notes'], ['pricing']]

const ANSWER = 'Version 2 finds anything twice as fast, and you can invite your whole team by email.'
const bars = [0.34, 0.46, 0.4, 0.55, 0.49, 0.6, 0.52, 0.66, 0.58, 0.7, 0.62, 0.74]

/** What someone has selected in the text. Without a selection, `start` and `end` are where they write. */
type Caret = { person: Person; start: number; end: number; isBlinking?: boolean; isNamed?: boolean }
type Pointer = { person: Person; place: Point; isDown: boolean; isNamed: boolean; opacity: number }

/** Everything that one of the two people sees at a moment */
type Scene = {
  viewer: Person
  /** `received` goes from 1 to 0 after the other person put it there */
  cards: Record<CardId, { place: Point; lift: number; tilt: number; received: number }>
  /** The open card, and how far it has grown into its document: from 0 to 1 */
  open: { id: CardId; progress: number }
  text: { value: string; carets: Caret[]; scroll: number }
  ai: {
    isPressed: boolean
    opened: number /** For how long it has been thinking */
    thinking?: number
    words: { text: string; shown: number }[]
  }
  signUps: { count: number; fade: number; bump: number; today: number; opened: number }
  pointers: Pointer[]
  /** Whether a visitor uses it */
  isInHand?: boolean
}

function getRows(order: Order) {
  return order.flatMap((column, i) => column.map((id, row) => ({ id, column: i, row })))
}

function getSlotOf(order: Order, id: CardId) {
  const column = order.findIndex((column) => column.includes(id))
  return { column, row: order[column].indexOf(id) }
}
