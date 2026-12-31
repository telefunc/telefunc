export {
  START,
  STILL,
  LENGTH,
  signals,
  getFilmScene,
  getFilmState,
  getLight,
  getAi,
  getSignUps,
  getOther,
  ASKED,
  RELEASED,
}

import type { Signal } from './field'
import { type Point, getSlot, inCard, places } from './places'
import { BEN, type CardId, MIA, OPENING, type Order, type Person, type Scene, answer, cards, getRows } from './scene'
import { clamp, glide, lerp, spring, typed } from './time'

// The film: two people get a release out. Everything on the screen is computed from the film's time, in seconds.

const LENGTH = 26.8
/** Where the page opens */
const START = 0.45
/** The frame for those who don't want things to move */
const STILL = 8
/** How much later the other person sees something */
const LAG = 0.07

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
  { person: BEN, card: 'login', from: 2.2, to: 3.2, order: [['invoices'], ['notes', 'login'], ['pricing', 'search']] },
  {
    person: BEN,
    card: 'notes',
    from: 17.3,
    to: 18.2,
    order: [['invoices'], ['login'], ['pricing', 'search', 'notes']],
  },
]

/** Each opens the card on their own screen, and closes it again */
const visits = [
  { opened: 5, closed: 15.95 },
  { opened: 4.55, closed: 15.25 },
]

/** What each person writes */
type Writing = { person: Person; line: number; text: string; clicked: number; from: number; to: number }
const writings: Writing[] = [
  { person: BEN, line: 2, text: 'Invite your team by email.', clicked: 6.15, from: 6.5, to: 9.1 },
  { person: MIA, line: 1, text: 'Search is now twice as fast.', clicked: 5.6, from: 5.95, to: 8.5 },
]

const ASKED = 10.4
const words = answer.map((_, i) => 11.5 + i * 0.17 + 0.05 * Math.sin(i * 7))

const RELEASED = 19
/** People sign up, slowly at first */
const signUps = Array.from({ length: 20 }, (_, i) => ({ at: 19.6 + 4.9 * Math.pow(i / 19, 0.72), people: 1 + (i % 3) }))

/** One way of the pointer, in a slight arc */
type Leg = [from: number, to: number, place: Point, bow: number]
const legs: Record<Person, Leg[]> = {
  [BEN]: [
    [1.05, 1.95, inCard(0, 0), 18],
    [2.2, 3.2, inCard(1, 1), 0],
    [3.9, 4.8, inCard(1, 0, 0.75), 16],
    [5.3, 6.05, places.thirdLine, -14],
    [9.45, 10.25, places.ask, 18],
    [11, 12, places.margin, -30],
    [15, 15.8, places.back, 34],
    [16.2, 17.05, inCard(1, 0), -14],
    [17.3, 18.2, inCard(2, 2), 0],
    [18.7, 19.7, places.aside, 20],
  ],
  [MIA]: [
    [0.5, 1.25, inCard(1, 0), 20],
    [1.5, 2.45, inCard(2, 1), 0],
    [3.4, 4.35, inCard(1, 0, 0.3), 24],
    [4.95, 5.5, places.secondLine, 12],
    [8.8, 9.7, places.corner, -24],
    [14.4, 15.1, places.back, 30],
    [15.6, 16.5, places.middle, 26],
    [19, 19.9, places.margin, 20],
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
    ai: getAi(getVisible(time, BEN, viewer)),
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
  for (const { person, card, from, to, order } of moves) {
    const now = getVisible(time, person, viewer)
    const next = getPlace(order, id)
    if (card !== id) {
      place = mix(place, next, spring(now - to - 0.08, 13))
      continue
    }
    const progress = (now - from) / (to - from)
    lift += spring(now - from + 0.12, 24) - spring(now - to - 0.06, 16)
    tilt += 2.6 * Math.sin(Math.PI * glide(progress)) * Math.sign(next.w - place.w)
    place = mix(place, next, glide(progress))
  }
  return { place, lift, tilt }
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
  // The pointer goes away while its person types
  const { from, to } = writings[person]
  const opacity = 1 - clamp((time - from) * 8) + clamp((time - to - 0.2) * 5)
  return { person, place, isDown: isDragging || isClicking, opacity }
}

function getClicks(person: Person) {
  const { opened, closed } = visits[person]
  const clicks = [opened - 0.05, closed - 0.05, writings[person].clicked]
  if (person === BEN) clicks.push(ASKED)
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
    const caret = { person, at: written.length, isBlinking: isTyping === false && now % 1 > 0.55 }
    lines[line] = { text: written, caret }
  }
  return lines
}

function getAi(time: number): Scene['ai'] {
  return {
    isPressed: time > ASKED - 0.04 && time < ASKED + 0.12,
    opened: spring(time - ASKED - 0.1, 9),
    isThinking: time > ASKED + 0.35 && time < words[0],
    words: words.map((from) => clamp((time - from) / 0.3)),
  }
}

function getSignUps(time: number) {
  const past = signUps.filter(({ at }) => at < time)
  const count = past.reduce((sum, { people }) => sum + people, 128)
  const latest = past.at(-1)
  let bump = 0
  if (latest) bump = Math.exp(-(time - latest.at) * 9)
  const height = past.reduce((sum, { at }) => sum + spring(time - at, 11), 0) / signUps.length
  return { count, bump, today: lerp(0.12, 1, height), opened: spring(time - RELEASED, 7.5) }
}

/** The film gets dark at its end, and starts again */
function getLight(time: number) {
  return Math.min(clamp(time / 0.4), clamp((LENGTH - time) / 0.4))
}

const signals = getAllSignals()

function getAllSignals() {
  const all: Signal[] = []
  for (const { person, from, to } of moves) {
    for (let at = from + 0.06; at < to; at += 0.2)
      all.push({ at, from: person, y: getPointer(at, person).place.y, reach: 58 })
    all.push({ at: to + 0.08, from: person, y: getPointer(to, person).place.y, reach: 150 })
  }
  for (const { person, line, from, to } of writings) {
    for (let at = from; at < to; at += 0.42) all.push({ at, from: person, y: places.lines[line], reach: 46 })
  }
  for (const at of words.filter((_, i) => i % 3 === 0)) all.push({ at, from: 'middle', y: 300, reach: 90 })
  for (const { at } of signUps.filter((_, i) => i % 2 === 0)) all.push({ at, from: 'middle', y: 190, reach: 150 })
  return all.sort((a, b) => a.at - b.at)
}

function mix(from: Point, to: Point, progress: number): Point {
  return {
    w: lerp(from.w, to.w, progress),
    x: lerp(from.x, to.x, progress),
    y: lerp(from.y, to.y, progress),
  }
}
