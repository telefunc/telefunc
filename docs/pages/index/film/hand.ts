export { Hand }

import type { Signal } from '../arrows/picture'
import { type Point, ROWS, getNearestSlot, getSlot, inCard, keepInside, places, toPixels } from './places'
import { BEN, type CardId, MIA, OPENING, type Order, type Person, type Scene, cards, getRows } from './scene'
import { ASKED, getAi, getFilmState, getSignUps } from './story'
import { clamp } from './time'
import { burst, createTrail, space, spark } from './trail'

/** How stiff the springs are: of what someone holds, of what makes room, and of what the other screen shows */
const HELD = 60
const MOVING = 17
const MIRRORED = 34
const OPENS = 11
const CLICK_DISTANCE = 5
/** How far a card that is let go flies on, in seconds of its speed */
const THROW = 0.14
const NEVER = 1e6

type Spring = { at: number; speed: number }
type Body = { x: Spring; y: Spring; lift: number; tilt: number }
type Grip = { person: Person; id: CardId; dx: number; dy: number; distance: number; before: Order }

/** The app in a visitor's hands. It goes on from the film, and shows the same scenes. */
class Hand {
  time = 0
  signals: Signal[] = []
  private space = space()
  private order: Order
  private openId: CardId = 'notes'
  private isOpen: boolean
  private open: Spring[]
  private signUps: Scene['signUps']
  private texts: Partial<Record<CardId, string>> = {}
  private caret: { person: Person; start: number; end: number } | undefined
  private scroll = 0
  private askedAt = NEVER
  private answer: string | undefined
  private grip: Grip | undefined
  private pointer: { person: Person; x: number; y: number; isDown: boolean } | undefined
  private bodies: Record<CardId, Body>[]
  private landed: { person: Person; id: CardId; at: number } | undefined
  private trails = [createTrail(BEN), createTrail(MIA)]

  constructor(
    filmTime: number,
    private width: number,
    scenes: Scene[],
  ) {
    const { order, isOpen, isAsked } = getFilmState(filmTime)
    this.order = order
    this.isOpen = isOpen
    this.open = scenes.map(({ open }) => ({ at: open.progress, speed: 0 }))
    this.signUps = scenes[0].signUps
    this.texts.notes = scenes[0].text.value
    if (isAsked) this.askedAt = 0
    if (isAsked) this.time = filmTime - ASKED
    this.bodies = scenes.map((scene) => {
      const all = cards.map(({ id }) => {
        const { place, lift, tilt } = scene.cards[id]
        const { x, y } = toPixels(place, width)
        return [id, { x: { at: x, speed: 0 }, y: { at: y, speed: 0 }, lift, tilt }]
      })
      return Object.fromEntries(all) as Record<CardId, Body>
    })
  }

  get isHolding() {
    return this.grip !== undefined
  }

  grab(person: Person, id: CardId, x: number, y: number) {
    const body = this.bodies[person][id]
    this.grip = { person, id, dx: x - body.x.at, dy: y - body.y.at, distance: 0, before: this.order }
    this.pointer = { person, x, y, isDown: true }
  }

  move(person: Person, x: number, y: number) {
    const { grip, pointer } = this
    this.pointer = { person, x, y, isDown: false }
    this.send(this.trails[person](this.time, x, y, grip !== undefined))
    if (!grip || !pointer) return
    const card = keepInside(x - grip.dx, y - grip.dy, this.width)
    const place = { x: card.x + grip.dx, y: card.y + grip.dy }
    this.pointer = { person, ...place, isDown: true }
    grip.distance += Math.hypot(place.x - pointer.x, place.y - pointer.y)
    this.put(grip.id, card.x, card.y)
  }

  /** The other cards make room for one that is here. Where the column is full, it stays where it was. */
  private put(id: CardId, x: number, y: number) {
    const { column, row } = getNearestSlot(x, y, this.width)
    const others = this.order.map((column) => column.filter((other) => other !== id))
    if (others[column].length === ROWS) return
    others[column].splice(row, 0, id)
    this.order = others
  }

  /** The window has another size: every card keeps its part of the width */
  resize(width: number) {
    const change = width / this.width
    if (this.pointer) this.pointer.x *= change
    for (const bodies of this.bodies) {
      for (const { id } of cards) bodies[id].x.at *= change
    }
    this.width = width
  }

  release() {
    const { grip, pointer } = this
    this.grip = undefined
    if (!grip || !pointer) return
    pointer.isDown = false
    if (grip.distance < CLICK_DISTANCE) return this.openCard(grip.person, grip.id)
    // A card that is thrown flies on
    const { x, y } = this.bodies[grip.person][grip.id]
    this.put(grip.id, x.at + THROW * x.speed, y.at + THROW * y.speed)
    this.land(grip.person, grip.id)
  }

  /** The card goes back: the visitor scrolls the page instead, or changed their mind */
  cancel() {
    if (this.grip) this.order = this.grip.before
    this.grip = undefined
  }

  /** Everything goes back to where the film starts */
  reset() {
    this.order = OPENING
    this.isOpen = false
    this.caret = undefined
    this.pointer = undefined
    this.signUps = { ...getSignUps(0), opened: this.signUps.opened }
  }

  /** Moves a card by columns and rows, for the keyboard */
  push(person: Person, id: CardId, columns: number, rows: number) {
    const { column, row } = this.getSlotOf(id)
    const { x, y } = toPixels(getSlot(column + columns, row + rows), this.width)
    this.put(id, x, y)
    this.land(person, id)
  }

  private getSlotOf(id: CardId) {
    const column = this.order.findIndex((column) => column.includes(id))
    return { column, row: this.order[column].indexOf(id) }
  }

  private land(person: Person, id: CardId) {
    this.landed = { person, id, at: this.time }
    const { column, row } = this.getSlotOf(id)
    this.send([burst(this.time, person, inCard(column, row))])
  }

  leave() {
    if (!this.grip) this.pointer = undefined
  }

  openCard(person: Person, id: CardId) {
    this.openId = id
    this.isOpen = true
    this.pointer = undefined
    this.texts[id] ??= `${cards.find((card) => card.id === id)?.text}\n`
    const end = this.text.length
    this.caret = { person, start: end, end }
    this.scroll = 0
    this.send([burst(this.time, person, places.margin)])
  }

  closeCard(person: Person) {
    this.isOpen = false
    this.caret = undefined
    this.send([burst(this.time, person, places.margin)])
  }

  private get text() {
    return this.texts[this.openId] ?? ''
  }

  write(person: Person, text: string) {
    this.texts[this.openId] = text
    this.pointer = undefined
    const line = text.slice(0, this.caret?.end).split('\n').length - 1
    const place = { w: 0.4, x: 0, y: places.lines[0] + 27 * line - this.scroll }
    this.send([spark(this.time, person, place, 0.6)])
  }

  /** Where the visitor writes, what they have selected, and how far they have scrolled the text */
  select(person: Person, start: number, end: number, scroll: number) {
    this.caret = { person, start, end }
    this.scroll = scroll
  }

  ask() {
    const isAnswering = this.time > this.askedAt && this.time - this.askedAt < 5
    if (isAnswering) return
    this.askedAt = this.time
    this.answer = summarize(this.text)
  }

  /** Goes on by some seconds */
  step(seconds: number) {
    this.time += seconds
    for (const open of this.open) chase(open, Number(this.isOpen), OPENS, seconds)
    this.signUps = { ...this.signUps, bump: 0, opened: this.signUps.opened * Math.exp(-9 * seconds) }
    for (const { id, column, row } of getRows(this.order)) {
      const slot = toPixels(getSlot(column, row), this.width)
      const { grip } = this
      for (const [viewer, bodies] of this.bodies.entries()) {
        const body = bodies[id]
        let target = slot
        let stiffness = MOVING
        const isHeld = grip?.id === id && grip.distance >= CLICK_DISTANCE
        if (isHeld && this.pointer) {
          target = { x: this.pointer.x - grip.dx, y: this.pointer.y - grip.dy }
          stiffness = HELD
          if (viewer !== grip.person) stiffness = MIRRORED
        }
        chase(body.x, target.x, stiffness, seconds)
        chase(body.y, target.y, stiffness, seconds)
        const tilt = clamp(Math.abs(body.x.speed) / 900) * Math.sign(body.x.speed) * 5
        // It reacts to the hand before it moves
        let lift = Number(isHeld)
        if (grip?.id === id && isHeld === false) lift = 0.4
        body.lift += (lift - body.lift) * (1 - Math.exp(-20 * seconds))
        body.tilt += (tilt * body.lift - body.tilt) * (1 - Math.exp(-12 * seconds))
      }
    }
  }

  getScene(viewer: Person): Scene {
    const all = cards.map(({ id }) => {
      const { x, y, lift, tilt } = this.bodies[viewer][id]
      let received = 0
      if (this.landed?.id === id && this.landed.person !== viewer)
        received = 1 - clamp((this.time - this.landed.at) / 0.7)
      return [id, { place: { w: 0, x: x.at, y: y.at }, lift, tilt, received }]
    })
    return {
      viewer,
      cards: Object.fromEntries(all) as Scene['cards'],
      open: { id: this.openId, progress: this.open[viewer].at },
      text: { value: this.text, carets: this.getCarets(), scroll: this.scroll },
      ai: getAi(this.time - this.askedAt + ASKED, this.answer),
      signUps: this.signUps,
      pointers: this.getPointers(viewer),
      isInHand: true,
    }
  }

  private getCarets() {
    if (!this.caret) return []
    return [{ ...this.caret, isNamed: true }]
  }

  private getPointers(viewer: Person) {
    const { pointer } = this
    // On their own screen, the visitor has their real pointer
    if (!pointer || pointer.person === viewer) return []
    const { x, y, isDown } = pointer
    return [{ person: pointer.person, place: { w: 0, x, y }, isDown, isNamed: !this.caret, opacity: 1 }]
  }

  private send(signals: Signal[]) {
    this.signals = this.signals.filter(({ at }) => this.time - at < 2).concat(signals.map(this.space))
  }
}

/** The first sentence of each line */
function summarize(text: string) {
  const sentences = text.split('\n').map((line) => line.split(/(?<=[.!?])\s/)[0])
  return sentences.filter((sentence) => sentence !== '').join(' ')
}

/** One step of a spring that doesn't bounce. It's exact, so it looks the same at any frame rate. */
function chase(spring: Spring, target: number, stiffness: number, seconds: number) {
  const decay = Math.exp(-stiffness * seconds)
  const distance = spring.at - target
  const push = (spring.speed + stiffness * distance) * seconds
  spring.speed = (spring.speed - stiffness * push) * decay
  spring.at = target + (distance + push) * decay
}
