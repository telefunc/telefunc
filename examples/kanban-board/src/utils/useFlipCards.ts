export { useFlipCards }

import { useCallback, useLayoutEffect, useRef, type RefObject } from 'react'
import type { Cursor, Task } from '../board'

type Column = { el: HTMLElement; left: number; height: number }
/** A card's slot in the list, and where the card shows: there, or under the pointer of who holds it. */
type Spot = { slot: HTMLElement; card: HTMLElement; status: string; left: number; top: number; x: number; y: number }
type Layout = { columns: Map<string, Column>; spots: Map<string, Spot> }

// A slide adds to those still running, so that a card turns around from where it is.
const slide: KeyframeAnimationOptions = { duration: 200, easing: 'ease-out', composite: 'add' }

/** Whenever the list changes, the cards slide to their slots, and the columns to their height. */
function useFlipCards(board: RefObject<HTMLElement | null>, tasks: Task[], filter: string) {
  const layout = useRef<Layout>({ columns: new Map(), spots: new Map() })

  const arrange = useCallback(
    (isSliding: boolean) => {
      if (!board.current) return
      const next = measure(board.current)
      for (const [id, spot] of next.spots) arrangeCard(spot, layout.current.spots.get(id), next.columns, isSliding)
      if (isSliding) slideColumns(layout.current.columns, next.columns)
      layout.current = next
    },
    [board],
  )

  useLayoutEffect(() => {
    arrange(matchMedia('(prefers-reduced-motion: reduce)').matches === false)
  }, [arrange, tasks])

  // The text wraps anew in another width or font.
  useLayoutEffect(() => {
    const observer = new ResizeObserver(() => arrange(false))
    for (const column of board.current?.querySelectorAll('.column__cards') ?? []) observer.observe(column)
    return () => observer.disconnect()
  }, [arrange, board, filter])

  /** Puts a held card under the pointer. */
  return useCallback((id: string, pointer: Cursor, grab: Cursor) => {
    const spot = layout.current.spots.get(id)
    if (!spot) return
    const { offsetWidth, offsetHeight } = spot.slot
    moveCard(spot, pointer.x - grab.x * offsetWidth, pointer.y - grab.y * offsetHeight)
  }, [])
}

function measure(board: HTMLElement): Layout {
  const columns = new Map<string, Column>()
  const spots = new Map<string, Spot>()
  for (const section of board.querySelectorAll<HTMLElement>(':scope > [data-status]')) {
    const { status } = section.dataset
    const el = section.querySelector<HTMLElement>('.column__cards')
    if (!status || !el) continue
    columns.set(status, { el, left: el.offsetLeft, height: el.offsetHeight })
    for (const slot of el.querySelectorAll<HTMLElement>('.slot')) {
      const { offsetLeft: left, offsetTop: top } = slot
      const card = slot.querySelector('article')
      if (card && slot.dataset.task) spots.set(slot.dataset.task, { slot, card, status, left, top, x: left, y: top })
    }
  }
  return { columns, spots }
}

function arrangeCard(spot: Spot, old: Spot | undefined, columns: Map<string, Column>, isSliding: boolean) {
  const { slot, card, status, left, top } = spot
  card.style.translate = ''
  const oldColumn = old && columns.get(old.status)
  // It just came to the board, or into view.
  if (!oldColumn) return
  const x = old.x - old.left + oldColumn.left
  const isHeld = card.matches('.card--held')
  if (isHeld) moveCard(spot, x, old.y)
  if (!isSliding) return
  if (!isHeld && !card.matches('.card--away')) {
    // Out of a hand, it lands over the others.
    if (old.x !== old.left || old.y !== old.top) card.animate({ zIndex: [40, 40] }, slide)
    return slideFrom(card, x - left, old.y - top)
  }
  // The card is in someone's hand. The outline of its slot slides within the column.
  if (old.status === status) slideFrom(slot, 0, old.top - top, '::before')
}

function slideColumns(old: Map<string, Column>, columns: Map<string, Column>) {
  for (const [status, { el, height }] of columns) {
    const grown = height - (old.get(status)?.height ?? height)
    if (grown !== 0) el.animate({ marginBottom: [`${-grown}px`, '0px'] }, slide)
  }
}

function moveCard(spot: Spot, x: number, y: number) {
  spot.x = x
  spot.y = y
  spot.card.style.translate = `${x - spot.left}px ${y - spot.top}px`
}

function slideFrom(el: HTMLElement, x: number, y: number, pseudoElement?: string) {
  if (x === 0 && y === 0) return
  el.animate({ translate: [`${x}px ${y}px`, '0px 0px'] }, { ...slide, pseudoElement })
}
