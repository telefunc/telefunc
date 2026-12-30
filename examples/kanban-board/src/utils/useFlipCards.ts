export { useFlipCards }

import { useCallback, useLayoutEffect, useRef, type RefObject } from 'react'
import type { Task } from '../board'

/** Smooth FLIP animation for cards moved by remote live updates (dnd-kit animates local drags). */
function useFlipCards(area: RefObject<HTMLDivElement | null>, tasks: Task[], activeId: string | null, filter: string) {
  const cardEls = useRef(new Map<string, HTMLElement>())
  const cardRects = useRef(new Map<string, { left: number; top: number }>())
  const wasDragging = useRef(false)

  const registerCard = useCallback((id: string, el: HTMLElement | null) => {
    if (el) cardEls.current.set(id, el)
    else cardEls.current.delete(id)
  }, [])

  useLayoutEffect(() => {
    const boardEl = area.current
    if (!boardEl) return
    if (activeId) {
      wasDragging.current = true
      return
    }
    const skipFlip = wasDragging.current || window.matchMedia('(prefers-reduced-motion: reduce)').matches
    wasDragging.current = false
    const boardRect = boardEl.getBoundingClientRect()
    const nextRects = new Map<string, { left: number; top: number }>()
    for (const [id, el] of cardEls.current) {
      const rect = el.getBoundingClientRect()
      const next = { left: rect.left - boardRect.left, top: rect.top - boardRect.top }
      nextRects.set(id, next)
      if (skipFlip) continue
      const prev = cardRects.current.get(id)
      if (!prev) continue
      const dx = prev.left - next.left
      const dy = prev.top - next.top
      if (Math.abs(dx) > 1 || Math.abs(dy) > 1) {
        el.animate([{ transform: `translate3d(${dx}px, ${dy}px, 0)` }, { transform: 'translate3d(0, 0, 0)' }], {
          duration: 220,
          easing: 'cubic-bezier(0.23, 1, 0.32, 1)',
        })
      }
    }
    cardRects.current = nextRects
  }, [area, tasks, activeId, filter])

  return registerCard
}
