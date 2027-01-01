export { cursorAt }

import { STATUSES, type Cursor } from '../board'

/** Projects a pointer event into column-relative board coordinates so cursors align across different viewports. */
function cursorAt(boardEl: HTMLDivElement | null, event: { clientX: number; clientY: number }): Cursor | null {
  if (!boardEl) return null
  let closest = Infinity
  let rect: DOMRect | undefined
  let index = 0
  for (const column of boardEl.querySelectorAll<HTMLElement>(':scope > [data-status]')) {
    const box = column.getBoundingClientRect()
    const distance = Math.max(0, box.left - event.clientX, event.clientX - box.right)
    if (distance >= closest) continue
    closest = distance
    rect = box
    index = STATUSES.findIndex((status) => status === column.dataset.status)
    if (distance === 0) break
  }
  if (rect === undefined || index < 0) return null
  const fraction = Math.min(0.9999, Math.max(0, (event.clientX - rect.left) / rect.width))
  return {
    x: (index + fraction) / STATUSES.length,
    y: Math.max(0, Math.round(event.clientY - rect.top)),
  }
}
