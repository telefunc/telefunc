export { START, LENGTH, signals, getFilmScene, getFilmState, getAi, getSignUps, getOther, ASKED, RELEASED }

import type { Signal } from '../arrows/picture'
import { type Point, getSlot, inCard, places, toPixels } from './places'
import {
  ANSWER,
  BEN,
  type CardId,
  type Caret,
  MIA,
  OPENING,
  type Order,
  type Person,
  type Scene,
  cards,
  getSlotOf,
} from './scene'
import { clamp, glide, lerp, spring, typed } from './time'
import { burst, createTrail, space, spark } from './trail'

// The film: two people get a release out. Everything on the screen is computed from the film's time, in seconds.

const LENGTH = 27.2
/** Where the page opens */
const START = 0.45
/** How much later the other person sees something */
const LAG = 0.14

/** Someone drags a card. The others make room once it lies there. */
type Move = { person: Person; card: CardId; from: number; to: number; order: Order }
const moveSearch: Move = {
  person: MIA,
  card: 'search',
  from: 1.5,
  to: 2.45,
  order: [['login', 'invoices'], ['notes'], ['pricing', 'search']],
}
const moveLogin: Move = {
  person: BEN,
  card: 'login',
  from: 3.05,
  to: 3.95,
  order: [['invoices'], ['notes', 'login'], ['pricing', 'search']],
}
const moveNotes: Move = {
  person: BEN,
  card: 'notes',
  from: 17.65,
  to: 18.55,
  order: [['invoices'], ['login'], ['pricing', 'search', 'notes']],
}
const moves = [moveSearch, moveLogin, moveNotes]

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

/** Mia selects the second sentence of the first line, and deletes it */
const selection = { start: 18, from: 9.45, to: 10.2, deleted: 10.55 }

const ASKED = 11.2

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
    [moveLogin.from, moveLogin.to, inCard(1, 1), 0],
    [4.5, 5.3, inCard(1, 0, 0.75), 16],
    [6.15, 6.9, places.thirdLine, -14],
    [10.15, 10.95, places.ask, 18],
    [11.8, 12.7, places.margin, -30],
    [15.4, 16.2, places.back, 34],
    [16.6, 17.4, inCard(1, 0), -14],
    [moveNotes.from, moveNotes.to, inCard(2, 2), 0],
    [19.1, 19.65, places.today, 12],
  ],
  [MIA]: [
    [0.5, 1.25, inCard(1, 0), 20],
    [moveSearch.from, moveSearch.to, inCard(2, 1), 0],
    [3.95, 4.85, inCard(1, 0, 0.3), 24],
    [5.35, 6, places.secondLine, 12],
    [8.95, 9.35, places.sentence, 6],
    [selection.from, selection.to, places.sentenceEnd, 0],
    [10.85, 11.55, places.corner, -14],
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
  const ai = getAi(getVisible(time, BEN, viewer))
  const otherPointer = getPointer(time - LAG, other)
  return {
    viewer,
    cards: getCards(time, viewer),
    open: { id: 'notes', progress: opened },
    text: getText(time, viewer),
    ai: { ...ai, isPressed: viewer === BEN && ai.isPressed },
    signUps: getSignUps(time),
    pointers: [{ ...otherPointer, opacity: otherPointer.opacity * together }, getPointer(time, viewer)],
  }
}

/** What a visitor finds when they take over */
function getFilmState(time: number) {
  if (time > RESET) return { order: OPENING, isOpen: false, isAsked: false }
  const order = moves.reduce((before, move) => {
    if (time < move.from) return before
    return move.order
  }, OPENING)
  const isOpen = visits.some(({ opened, closed }) => time > opened && time < closed)
  return { order, isOpen, isAsked: isOpen && time > ASKED }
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
  const { column, row } = getSlotOf(order, id)
  return getSlot(column, row)
}

function getPointer(time: number, person: Person) {
  let place = resting[person]
  for (const [from, to, next, bow] of legs[person]) {
    const progress = glide((time - from) / (to - from))
    place = mix(place, next, progress)
    place = { ...place, y: place.y - bow * Math.sin(Math.PI * progress) }
  }
  const isSelecting = person === MIA && time > selection.from - 0.1 && time < selection.to + 0.1
  const isDragging = moves.some((move) => move.person === person && time > move.from - 0.14 && time < move.to + 0.06)
  const isClicking = getClicks(person).some((click) => time > click - 0.04 && time < click + 0.13)
  // It's only there for what its person does with it
  const opacity = legs[person].map(([from, to]) => clamp((time - from + 0.3) * 6) * clamp((to + 0.6 - time) * 4))
  // While they write, their caret has the name
  const { clicked, to } = writings[person]
  const isWriting = clamp((time - clicked) * 11) - clamp((time - to - 0.05) * 8)
  return {
    person,
    place,
    isDown: isDragging || isSelecting || isClicking,
    isNamed: hasNamedCaret(person, time) === false,
    opacity: Math.max(...opacity) * (1 - isWriting),
  }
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

function getText(time: number, viewer: Person): Scene['text'] {
  const text = cards.find(({ id }) => id === 'notes')?.text ?? ''
  const lines = [text, '', '']
  for (const { person, line, text, from, to } of writings) {
    lines[line] = typed(text, from, to, getVisible(time, person, viewer))
  }
  const { start, from, to, deleted } = selection
  const now = getVisible(time, MIA, viewer)
  if (now > deleted) lines[0] = text.slice(0, start)

  const carets = new Map<Person, Caret>()
  for (const { person, line, clicked, from, to } of writings) {
    const now = getVisible(time, person, viewer)
    if (now < clicked) continue
    const at = lines.slice(0, line + 1).join('\n').length
    const isTyping = now > from && now < to
    carets.set(person, {
      person,
      start: at,
      end: at,
      isBlinking: !isTyping && getBlink(now),
      isNamed: hasNamedCaret(person, now),
    })
  }
  if (now > from) {
    // Mia's caret goes along with her pointer
    const end = Math.round(lerp(start, text.length, glide((now - from) / (to - from))))
    carets.set(MIA, { person: MIA, start, end, isNamed: true })
  }
  if (now > deleted) {
    const isNamed = hasNamedCaret(MIA, now)
    carets.set(MIA, { person: MIA, start, end: start, isBlinking: getBlink(now), isNamed })
  }
  return { value: lines.join('\n'), carets: [...carets.values()], scroll: 0 }
}

/** Whether someone's name is at their caret, and not at their pointer */
function hasNamedCaret(person: Person, time: number) {
  const { clicked, to } = writings[person]
  if (person === MIA) return time > clicked && time < selection.deleted + 0.5
  return time > clicked && time < to + 0.4
}

/** Whether a resting caret is hidden */
function getBlink(time: number) {
  return time % 1.06 > 0.53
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
  if (latest && time - latest.at < 1) bump = Math.exp(-(time - latest.at) * 9)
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

/** As wide as a screen is on a desktop */
const WIDTH = 384
const signals = getAllSignals()

/** What people do is what goes from one screen to the other: how they move, each letter, and each change */
function getAllSignals(): Signal[] {
  const all: Signal[] = []
  for (const person of [BEN, MIA] as const) {
    const follow = createTrail(person)
    for (const [from, to] of legs[person]) {
      for (let time = from; time < to; time += 1 / 60) {
        const { place, isDown } = getPointer(time, person)
        const { x, y } = toPixels(place, WIDTH)
        if (isTogether(time)) all.push(...follow(time, x, y, isDown))
      }
    }
  }
  for (const { person, card, to, order } of moves) all.push(burst(to, person, getPlace(order, card)))
  for (const { person, line, text, from, to } of writings) {
    let written = 0
    for (let time = from; time <= to; time += 1 / 60) {
      const { length } = typed(text, from, to, time)
      if (length > written) all.push(spark(time, person, { w: 0, x: 28 + 7 * length, y: places.lines[line] }, 0.6))
      written = length
    }
  }
  all.push(burst(selection.deleted, MIA, places.sentence), burst(ASKED, BEN, places.ask))
  for (const i of ANSWER.split(' ').keys()) {
    const line = Math.floor(i / 7)
    all.push(spark(getWordTime(i), BEN, { w: 0.5, x: 0, y: 236 + 20 * line }, 0.6))
  }
  for (const { at, people } of signUps) all.push(spark(at, BEN, { w: 0.9, x: 0, y: 270 }, 0.4 + 0.2 * people))
  return all.sort((a, b) => a.at - b.at).map(space())
}

/** Whether both look at the same page, and see what the other one does */
function isTogether(time: number) {
  return Math.abs(getOpened(time, BEN) - getOpened(time, MIA)) < 0.5
}

function mix(from: Point, to: Point, progress: number): Point {
  return {
    w: lerp(from.w, to.w, progress),
    x: lerp(from.x, to.x, progress),
    y: lerp(from.y, to.y, progress),
  }
}
