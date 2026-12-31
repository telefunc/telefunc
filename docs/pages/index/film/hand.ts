export { Hand }

import type { Signal } from './field'
import { getNearestSlot, getSlot, places, toPixels } from './places'
import { type CardId, type Order, type Person, type Scene, cards, getRows } from './scene'
import { ASKED, getAi, getFilmState, getSignUps } from './story'
import { clamp } from './time'

/** How stiff the springs are: of what someone holds, of what makes room, and of what the other screen shows */
const HELD = 60
const MOVING = 17
const MIRRORED = 34
const CLICK_DISTANCE = 5
/** How far a card that is let go flies on, in seconds of its speed */
const THROW = 0.14
const NEVER = 1e6

type Body = { x: number; y: number; vx: number; vy: number; lift: number; tilt: number }
type Grip = { person: Person; id: CardId; dx: number; dy: number; distance: number }

/** The app in a visitor's hands. It goes on from the film, and shows the same scenes. */
class Hand {
  time = 0
  signals: Signal[] = []
  isTyping = false
  private order: Order
  private openId: CardId = 'notes'
  private isOpen: boolean
  private open = [0, 0]
  private lines: Record<string, string[]> = {}
  private caret: { person: Person; line: number; at: number } | undefined
  private askedAt = NEVER
  private grip: Grip | undefined
  private pointer: { person: Person; x: number; y: number; isDown: boolean } | undefined
  private bodies: Record<CardId, Body>[]
  private lastSignal = 0

  constructor(
    filmTime: number,
    private width: number,
    scenes: Scene[],
  ) {
    const { order, isOpen, lines, isAsked } = getFilmState(filmTime)
    this.order = order
    this.isOpen = isOpen
    this.open = scenes.map(({ open }) => open.progress)
    this.lines.notes = lines
    if (isAsked) this.askedAt = 0
    if (isAsked) this.time = filmTime - ASKED
    this.bodies = scenes.map((scene) => {
      const all = cards.map(({ id }) => {
        const { place, lift, tilt } = scene.cards[id]
        return [id, { ...toPixels(place, width), vx: 0, vy: 0, lift, tilt }]
      })
      return Object.fromEntries(all) as Record<CardId, Body>
    })
  }

  grab(person: Person, id: CardId, x: number, y: number) {
    const body = this.bodies[person][id]
    this.grip = { person, id, dx: x - body.x, dy: y - body.y, distance: 0 }
    this.pointer = { person, x, y, isDown: true }
  }

  move(person: Person, x: number, y: number) {
    const before = this.pointer
    this.pointer = { person, x, y, isDown: this.grip !== undefined }
    if (!this.grip || !before) return
    this.grip.distance += Math.hypot(x - before.x, y - before.y)
    this.send(person, y, 58, 0.16)
    this.put(this.grip.id, x - this.grip.dx, y - this.grip.dy)
  }

  /** The other cards make room for one that is here */
  private put(id: CardId, x: number, y: number) {
    const { column, row } = getNearestSlot(x, y, this.width)
    this.order = this.order.map((column) => column.filter((other) => other !== id))
    this.order[column].splice(row, 0, id)
  }

  release() {
    const { grip, pointer } = this
    this.grip = undefined
    if (!grip || !pointer) return
    pointer.isDown = false
    if (grip.distance < CLICK_DISTANCE) return this.openCard(grip.person, grip.id)
    // A card that is thrown flies on
    const { x, y, vx, vy } = this.bodies[grip.person][grip.id]
    this.put(grip.id, x + THROW * vx, y + THROW * vy)
    this.send(grip.person, pointer.y, 150)
  }

  leave() {
    if (!this.grip) this.pointer = undefined
  }

  openCard(person: Person, id: CardId) {
    this.openId = id
    this.isOpen = true
    this.lines[id] ??= [cards.find((card) => card.id === id)?.text ?? '', '', '']
    // The visitor goes on in the first empty line
    const empty = this.lines[id].indexOf('')
    let line = this.lines[id].length - 1
    if (empty !== -1) line = empty
    this.caret = { person, line, at: this.lines[id][line].length }
    this.send(person, 60, 150)
  }

  closeCard(person: Person) {
    this.isOpen = false
    this.caret = undefined
    this.isTyping = false
    this.send(person, 60, 150)
  }

  write(person: Person, line: number, text: string, at: number) {
    this.lines[this.openId][line] = text
    this.caret = { person, line, at }
    this.isTyping = true
    this.send(person, places.lines[line], 46, 0.12)
  }

  ask() {
    const isAnswering = this.time > this.askedAt && this.time - this.askedAt < 5
    if (isAnswering === false) this.askedAt = this.time
  }

  /** Goes on by some seconds. The springs are exact, so they look the same at any frame rate. */
  step(seconds: number) {
    this.time += seconds
    this.open = this.open.map((progress) => {
      return progress + (Number(this.isOpen) - progress) * (1 - Math.exp(-9 * seconds))
    })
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
        chase(body, target, stiffness, seconds)
        const tilt = clamp(Math.abs(body.vx) / 900) * Math.sign(body.vx) * 5
        body.lift += (Number(isHeld) - body.lift) * (1 - Math.exp(-14 * seconds))
        body.tilt += (tilt * body.lift - body.tilt) * (1 - Math.exp(-12 * seconds))
      }
    }
  }

  getScene(viewer: Person): Scene {
    const all = cards.map(({ id }) => {
      const { x, y, lift, tilt } = this.bodies[viewer][id]
      return [id, { place: { w: 0, x, y }, lift, tilt }]
    })
    const ai = getAi(this.time - this.askedAt + ASKED)
    return {
      viewer,
      cards: Object.fromEntries(all) as Scene['cards'],
      open: { id: this.openId, progress: this.open[viewer] },
      lines: (this.lines[this.openId] ?? []).map((text, line) => {
        const { caret } = this
        if (caret?.line !== line) return { text }
        return { text, caret: { person: caret.person, at: caret.at, isBlinking: false } }
      }),
      ai,
      signUps: getSignUps(0),
      pointers: this.getPointers(viewer),
      isInHand: true,
    }
  }

  private getPointers(viewer: Person) {
    const { pointer } = this
    // On their own screen, the visitor has their real pointer
    if (!pointer || pointer.person === viewer) return []
    const { x, y, isDown } = pointer
    return [{ person: pointer.person, place: { w: 0, x, y }, isDown, opacity: 1 }]
  }

  private send(person: Person, y: number, reach: number, pause = 0) {
    if (this.time - this.lastSignal < pause) return
    this.lastSignal = this.time
    this.signals = this.signals.filter(({ at }) => this.time - at < 2)
    this.signals.push({ at: this.time, from: person, y, reach })
  }
}

/** One step of a spring that doesn't bounce */
function chase(body: Body, target: { x: number; y: number }, stiffness: number, seconds: number) {
  const decay = Math.exp(-stiffness * seconds)
  const x = body.x - target.x
  const y = body.y - target.y
  const pushX = (body.vx + stiffness * x) * seconds
  const pushY = (body.vy + stiffness * y) * seconds
  body.vx = (body.vx - stiffness * pushX) * decay
  body.vy = (body.vy - stiffness * pushY) * decay
  body.x = target.x + (x + pushX) * decay
  body.y = target.y + (y + pushY) * decay
}
