export { useFlipCards, settle }
export type { Drag }

import { useCallback, useLayoutEffect, useRef } from 'react'
import type { Cursor, Status, Task } from '../board'

type Drag = Cursor & { status: Status } & ({ grab: Cursor } | { position: number })
type Place = Pick<Task, 'status' | 'position'> & {
  el: HTMLElement
  left: number
  top: number
  width: number
  height: number
  x: number
  y: number
  held?: boolean
  slide?: { animation: Animation; from: Cursor }
}
type Column = { el: HTMLElement; height?: number; isHeld?: boolean; slide?: Animation }
// The gap between cards in .column__cards, and its height without a card.
const gap = 8
const emptyHeight = 40
const settle = { duration: 200, easing: 'ease-out' }

/** Keep the actual card under the remote pointer, even when React moves it to a new column, and let the columns fit. */
function useFlipCards(tasks: Task[], activeId: string | null, filter: string) {
  const cardEls = useRef(new Map<string, HTMLElement>())
  const columns = useRef(new Map<Status, Column>())
  const places = useRef(new Map<string, Place>())
  const held = useRef(new Map<string, Drag>())
  const releases = useRef(new Map<string, number>())

  const registerCard = useCallback((id: string, el: HTMLElement | null) => {
    if (el) cardEls.current.set(id, el)
    else cardEls.current.delete(id)
  }, [])

  const registerColumn = useCallback((status: Status, el: HTMLElement | null) => {
    if (el) columns.current.set(status, { el })
    else columns.current.delete(status)
  }, [])

  const showDrags = useCallback((drags: Map<string, Drag>) => {
    if (held.current.size === 0 && drags.size === 0) return
    for (const [id, drag] of held.current) {
      if ('grab' in drag && drags.has(id) === false) held.current.delete(id)
    }
    for (const [id, drag] of drags) {
      clearTimeout(releases.current.get(id))
      releases.current.delete(id)
      held.current.set(id, drag)
      if ('grab' in drag) continue
      const card = places.current.get(id)
      if (card?.status === drag.status && card.position === drag.position) {
        held.current.delete(id)
        continue
      }
      // A refused write has no live query update. Return to the saved order in that case.
      const timer = window.setTimeout(() => {
        releases.current.delete(id)
        held.current.delete(id)
        show(places.current, held.current, columns.current)
      }, 4000)
      releases.current.set(id, timer)
    }
    show(places.current, held.current, columns.current)
  }, [])

  useLayoutEffect(() => {
    const timers = releases.current
    return () => timers.forEach((timer) => clearTimeout(timer))
  }, [])

  useLayoutEffect(() => {
    const previous = places.current
    const next = new Map<string, Place>()
    places.current = next
    // dnd-kit moves the cards of one's own drag.
    if (activeId) {
      for (const { el, slide } of previous.values()) {
        slide?.animation.cancel()
        el.style.translate = ''
        el.classList.remove('card--held')
      }
      places.current = new Map()
    }
    for (const { id, status, position } of tasks) {
      const el = cardEls.current.get(id)
      if (el === undefined) continue
      const { offsetLeft: left, offsetTop: top, offsetWidth: width, offsetHeight: height } = el
      const old = previous.get(id)
      if (releases.current.has(id) && (old?.status !== status || old.position !== position)) {
        clearTimeout(releases.current.get(id))
        releases.current.delete(id)
        held.current.delete(id)
      }
      const x = old?.x ?? left
      const y = old?.y ?? top
      next.set(id, { el, status, position, left, top, width, height, x, y, slide: old?.slide })
    }
    if (activeId) fitColumns(next, new Map(), columns.current)
    else show(next, held.current, columns.current)
  }, [tasks, activeId, filter])

  return { registerCard, registerColumn, showDrags }
}

function show(places: Map<string, Place>, held: Map<string, Drag>, columns: Map<Status, Column>) {
  if (places.size === 0) return
  arrange(places, held)
  fitColumns(places, held, columns)
}

function arrange(places: Map<string, Place>, held: Map<string, Drag>) {
  const reduced = matchMedia('(prefers-reduced-motion: reduce)').matches
  for (const [id, card] of places) {
    const drag = held.get(id)
    let x = card.left
    let y = card.top
    if (drag && 'grab' in drag) {
      x = drag.x - drag.grab.x * card.width
      y = drag.y - drag.grab.y * card.height
    } else if (drag) {
      x = drag.x
      y = drag.y
      for (const [otherId, other] of places) {
        if (otherId !== id && other.status === drag.status && other.position < drag.position) y += other.height + gap
      }
    } else {
      for (const [otherId, other] of held) {
        const moving = places.get(otherId)
        if (moving === undefined) continue
        // Close the old gap and open one at the pointer or the position chosen by the author.
        const space = moving.height + gap
        if (card.status === moving.status && card.top > moving.top) y -= space
        if (card.status !== other.status) continue
        if ('grab' in other) {
          const center = other.y + (0.5 - other.grab.y) * moving.height
          if (center < card.top + card.height / 2) y += space
        } else if (card.position > other.position) y += space
      }
    }
    const lifted = drag !== undefined && 'grab' in drag
    if (card.x === x && card.y === y && card.held === lifted) continue
    move(card, x, y, lifted, reduced)
  }
}

/** A column is as high as its cards and those held over it. */
function fitColumns(places: Map<string, Place>, held: Map<string, Drag>, columns: Map<Status, Column>) {
  for (const [status, column] of columns) {
    let height = -gap
    for (const [id, card] of places) {
      const shownIn = held.get(id)?.status ?? card.status
      if (shownIn === status) height += card.height + gap
    }
    resize(column, Math.max(height, emptyHeight), held.size > 0)
  }
}

function resize(column: Column, height: number, isHeld: boolean) {
  const { el, slide } = column
  if (column.height === height && column.isHeld === isHeld) return
  let from = column.height
  if (slide?.playState === 'running') from = el.getBoundingClientRect().height
  if (isHeld) el.style.height = `${height}px`
  else el.style.height = ''
  column.isHeld = isHeld
  if (column.height === height) return
  slide?.cancel()
  column.height = height
  if (from === undefined || matchMedia('(prefers-reduced-motion: reduce)').matches) return
  column.slide = el.animate([{ height: `${from}px` }, { height: `${height}px` }], settle)
}

function move(card: Place, x: number, y: number, lifted: boolean, reduced: boolean) {
  const { el } = card
  // A refetch can replace the DOM node halfway through the drop.
  const from = { x: card.x, y: card.y }
  if (card.slide) {
    const { animation, from: start } = card.slide
    const progress = animation.effect?.getComputedTiming().progress ?? 1
    from.x += (start.x - from.x) * (1 - progress)
    from.y += (start.y - from.y) * (1 - progress)
    animation.cancel()
    card.slide = undefined
  }
  const start = translate(card, from.x, from.y)
  const end = translate(card, x, y)
  el.classList.toggle('card--held', lifted)
  if (x === card.left && y === card.top) el.style.translate = ''
  else el.style.translate = end
  if (lifted === false && reduced === false && start !== end) {
    const animation = el.animate([{ translate: start }, { translate: end }], settle)
    card.slide = { animation, from }
  }
  card.x = x
  card.y = y
  card.held = lifted
}

function translate(card: Place, x: number, y: number) {
  return `${x - card.left}px ${y - card.top}px`
}
