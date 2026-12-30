export { cursorAt }

import { STATUSES, type Cursor, type Status } from '../board'

/** Projects a pointer event into column-relative board coordinates so cursors align across different viewports. */
function cursorAt(boardEl: HTMLDivElement | null, event: { clientX: number; clientY: number }): Cursor | null {
  if (!boardEl) return null
  const shown = [...boardEl.querySelectorAll<HTMLElement>(':scope > [data-status]')]
  if (shown.length === 0) return null
  const distance = (element: HTMLElement) => {
    const { left, right } = element.getBoundingClientRect()
    return Math.max(0, left - event.clientX, event.clientX - right)
  }
  const column = shown.reduce((best, next) => (distance(next) < distance(best) ? next : best))
  const rect = column.getBoundingClientRect()
  const index = STATUSES.indexOf(column.dataset.status as Status)
  const fraction = Math.min(0.9999, Math.max(0, (event.clientX - rect.left) / rect.width))
  return {
    x: (index + fraction) / STATUSES.length,
    y: Math.max(0, Math.round(event.clientY - rect.top)),
  }
}
