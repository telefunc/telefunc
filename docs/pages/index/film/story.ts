export { START, LENGTH, signals, getFilmScene, getFilmState, getAi, getSignUps, getOther, ASKED, RELEASED }

import type { Signal } from './field'
import { type Point, getSlot, inCard, places } from './places'
import { ANSWER, BEN, type CardId, MIA, OPENING, type Order, type Person, type Scene, cards, getRows } from './scene'
import { clamp, glide, lerp, spring, typed } from './time'

// The film: two people get a release out. Everything on the screen is computed from the film's time, in seconds.

const LENGTH = 27.2
/** Where the page opens */
const START = 0.45
/** How much later the other person sees something */
const LAG = 0.14

/** Someone drags a card. The others make room once it lies there. */
type Move = { person: Person; card: CardId; from: number; to: number; order: Order }
const moves: Move[] = [
  {
    person: MIA,
    card: 'search',
    from: 1.5,
    to: 2.45,
    order: [['login', 'invoices'], ['notes'], ['pricing', 'search']],
  },
  {
    person: BEN,
    card: 'login',
    from: 3.05,
    to: 3.95,
    order: [['invoices'], ['notes', 'login'], ['pricing', 'search']],
  },
  {
    person: BEN,
    card: 'notes',
    from: 17.65,
    to: 18.55,
    order: [['invoices'], ['login'], ['pricing', 'search', 'notes']],
  },
]

/** Each opens the card on their own screen, and closes it again */
const visits = [
  { opened: 5.45, closed: 16.35 },
  { opened: 5, closed: 15.65 },
]

/** What each person writes */
type Writing = { person: Person; line: number; text: string; clicked: number; from: number; to: number }
const writings: Writing[] = [
  { person: BEN, line: 2, text: 'Invite your team by email.', clicked: 7, from: 7.35, to: 9.7 },
  { person: MIA, line: 1, text: 'Search is now twice as fast.', clicked: 6.1, from: 6.4, to: 8.8 },
]

const ASKED = 10.8

/** The first people sign up after the release, and then the line grows into the chart */
const RELEASED = 19.75
const signUps = [
  { at: 19, people: 1 },
  { at: 19.35, people: 2 },
  ...Array.from({ length: 18 }, (_, i) => ({ at: 20.3 + 4.8 * Math.pow(i / 17, 0.72), people: 1 + (i % 3) })),
]

/** Behind the chart, the board is as it was. Then the chart goes back into its line, and the film starts again. */
const RESET = 25.7

/** One way of the pointer, in a slight arc */
type Leg = [from: number, to: number, place: Point, bow: number]
const legs: Record<Person, Leg[]> = {
  [BEN]: [
    [2.35, 2.9, inCard(0, 0), 14],
    [3.05, 3.95, inCard(1, 1), 0],
    [4.5, 5.3, inCard(1, 0, 0.75), 16],
    [6.15, 6.9, places.thirdLine, -14],
    [9.95, 10.65, places.ask, 18],
    [11.4, 12.3, places.margin, -30],
    [15.4, 16.2, places.back, 34],
    [16.6, 17.4, inCard(1, 0), -14],
    [17.65, 18.55, inCard(2, 2), 0],
    [19.1, 19.65, places.today, 12],
  ],
  [MIA]: [
    [0.5, 1.25, inCard(1, 0), 20],
    [1.5, 2.45, inCard(2, 1), 0],
    [3.95, 4.85, inCard(1, 0, 0.3), 24],
    [5.35, 6, places.secondLine, 12],
    [9.2, 10, places.corner, -24],
    [14.75, 15.5, places.back, 30],
    [15.9, 16.7, places.middle, 26],
  ],
}
const resting: Record<Person, Point> = { [BEN]: places.middle, [MIA]: places.corner }

function getVisible(time: number, person: Person, viewer: Person) {
  if (person === viewer) return time
  return time - LAG
}

function getFilmScene(time: number, viewer: Person): Scene {
  const other = getOther(viewer)
  const opened = getOpened(time, viewer)
  // The other one's pointer only shows where both are
  const together = 1 - Math.abs(opened - getOpened(time, other))
  const otherPointer = getPointer(time - LAG, other)
  return {
    viewer,
    cards: getCards(time, viewer),
    open: { id: 'notes', progress: opened },
    lines: getLines(time, viewer),
    ai: { ...getAi(getVisible(time, BEN, viewer)), isPressed: viewer === BEN && getAi(time).isPressed },
    signUps: getSignUps(time),
    pointers: [{ ...otherPointer, opacity: otherPointer.opacity * together }, getPointer(time, viewer)],
  }
}

/** What a visitor finds when they take over */
function getFilmState(time: number) {
  const order = moves.reduce((before, move) => {
    if (time < move.from) return before
    return move.order
  }, OPENING)
  const isOpen = visits.some(({ opened, closed }) => time > opened && time < closed)
  return { order, isOpen, lines: getLines(time, BEN).map(({ text }) => text), isAsked: isOpen && time > ASKED }
}

function getOther(person: Person): Person {
  if (person === BEN) return MIA
  return BEN
}

function getCards(time: number, viewer: Person) {
  const all = cards.map(({ id }) => [id, getCard(time, viewer, id)])
  return Object.fromEntries(all) as Scene['cards']
}

function getCard(time: number, viewer: Person, id: CardId) {
  let place = getPlace(OPENING, id)
  let lift = 0
  let tilt = 0
  let received = 0
  if (time > RESET) return { place, lift, tilt, received }
  for (const { person, card, from, to, order } of moves) {
    const now = getVisible(time, person, viewer)
    const next = getPlace(order, id)
    if (card !== id) {
      place = mix(place, next, spring(now - to - 0.08, 13))
      continue
    }
    const progress = (now - from) / (to - from)
    lift += spring(now - from + 0.12, 24) - spring(now - to - 0.06, 16)
    if (person !== viewer && now > to) received = 1 - clamp((now - to) / 0.7)
    tilt += 2.6 * Math.sin(Math.PI * glide(progress)) * Math.sign(next.w - place.w)
    place = mix(place, next, glide(progress))
  }
  return { place, lift, tilt, received }
}

function getPlace(order: Order, id: CardId) {
  const slot = getRows(order).find((other) => other.id === id)
  return getSlot(slot?.column ?? 0, slot?.row ?? 0)
}

function getPointer(time: number, person: Person) {
  let place = resting[person]
  for (const [from, to, next, bow] of legs[person]) {
    const progress = glide((time - from) / (to - from))
    place = mix(place, next, progress)
    place = { ...place, y: place.y - bow * Math.sin(Math.PI * progress) }
  }
  const isDragging = moves.some((move) => move.person === person && time > move.from - 0.14 && time < move.to + 0.06)
  const isClicking = getClicks(person).some((click) => time > click - 0.04 && time < click + 0.13)
  // It's only there for what its person does with it
  const opacity = legs[person].map(([from, to]) => clamp((time - from + 0.3) * 6) * clamp((to + 0.6 - time) * 4))
  // While they write, their caret has the name
  const { clicked, to } = writings[person]
  const isWriting = clamp((time - clicked) * 11) - clamp((time - to - 0.2) * 5)
  return { person, place, isDown: isDragging || isClicking, opacity: Math.max(...opacity) * (1 - isWriting) }
}

function getClicks(person: Person) {
  const { opened, closed } = visits[person]
  const clicks = [opened - 0.05, closed - 0.05, writings[person].clicked]
  if (person === BEN) clicks.push(ASKED, RELEASED)
  return clicks
}

/** 0 on the board, 1 in the document */
function getOpened(time: number, person: Person) {
  const { opened, closed } = visits[person]
  return spring(time - opened, 10) - spring(time - closed, 12)
}

function getLines(time: number, viewer: Person) {
  const lines: Scene['lines'] = [
    { text: cards.find(({ id }) => id === 'notes')?.text ?? '' },
    { text: '' },
    { text: '' },
  ]
  for (const { person, line, text, clicked, from, to } of writings) {
    const now = getVisible(time, person, viewer)
    if (now < clicked) continue
    const written = typed(text, from, to, now)
    const isTyping = now > from && now < to
    const isBlinking = isTyping === false && now % 1 > 0.55
    const caret = { person, at: written.length, isBlinking, isNamed: now < to + 0.4 }
    lines[line] = { text: written, caret }
  }
  return lines
}

function getAi(time: number, text = ANSWER): Scene['ai'] {
  return {
    isPressed: time > ASKED - 0.04 && time < ASKED + 0.12,
    opened: spring(time - ASKED - 0.1, 9),
    thinking: getThinking(time - ASKED - 0.35, getWordTime(0) - ASKED - 0.35),
    words: text.split(' ').map((text, i) => ({ text, shown: clamp((time - getWordTime(i)) / 0.3) })),
  }
}

function getThinking(time: number, length: number) {
  if (time > 0 && time < length) return time
}

/** When a word of the answer comes */
function getWordTime(i: number) {
  return ASKED + 1.1 + i * 0.14 + 0.04 * Math.sin(i * 7)
}

function getSignUps(time: number): Scene['signUps'] {
  const again = glide((time - RESET - 0.15) / 0.7)
  const past = signUps.filter(({ at }) => at < time && again < 0.7)
  const latest = past.at(-1)
  let bump = 0
  if (latest) bump = Math.exp(-(time - latest.at) * 9)
  const height = past.reduce((sum, { at }) => sum + spring(time - at, 11), 0) / signUps.length
  return {
    count: past.reduce((sum, { people }) => sum + people, 128),
    // It changes to the first count while nobody can read it
    fade: clamp(Math.abs(again - 0.7) * 5),
    bump,
    today: lerp(0.12, 1, height),
    opened: spring(time - RELEASED, 7.5) * (1 - again),
  }
}

const signals = getAllSignals()

function getAllSignals() {
  const all: Signal[] = []
  // The light arrives on the other screen as the card there starts to move
  for (const { person, from, to } of moves) {
    all.push({ at: from - 0.1, from: person, place: getPointer(from, person).place, reach: 80 })
    all.push({ at: to - 0.02, from: person, place: getPointer(to, person).place, reach: 150 })
  }
  for (const { person, line, from, to } of writings) {
    const place = { w: 0.2 + 0.4 * person, x: 0, y: places.lines[line] + 13 }
    for (let at = from; at < to; at += 0.4) all.push({ at, from: person, place, reach: 17 })
  }
  all.push({ at: ASKED - 0.05, from: BEN, place: places.ask, reach: 60 })
  for (let i = 0; i < ANSWER.split(' ').length; i += 3)
    all.push({ at: getWordTime(i), from: 'middle', place: { w: 0.5, x: 0, y: 258 }, reach: 70 })
  for (const { at } of signUps.filter((_, i) => i < 2 || i % 2 === 0))
    all.push({ at: at - 0.05, from: 'middle', place: { w: 0.5, x: 0, y: 180 }, reach: 130 })
  return all.sort((a, b) => a.at - b.at)
}

function mix(from: Point, to: Point, progress: number): Point {
  return {
    w: lerp(from.w, to.w, progress),
    x: lerp(from.x, to.x, progress),
    y: lerp(from.y, to.y, progress),
  }
}
