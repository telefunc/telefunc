export { glidePointers }

import type { Collaborator, SocketId } from '@excalidraw/excalidraw/types'

type Collaborators = Map<SocketId, Collaborator>

/** How much of the way a pointer goes in a frame */
const STEP = 0.4

/** Moves people's pointers at display rate, as their positions arrive about 30 times a second. */
function glidePointers(show: (collaborators: Collaborators) => void) {
  let target: Collaborators = new Map()
  let shown: Collaborators = new Map()
  let frame: number | undefined

  function step() {
    frame = undefined
    const next: Collaborators = new Map()
    for (const [id, person] of target) {
      const from = shown.get(id)?.pointer
      const to = person.pointer
      if (!from || !to || Math.hypot(to.x - from.x, to.y - from.y) < 0.5) {
        next.set(id, person)
        continue
      }
      const x = from.x + (to.x - from.x) * STEP
      const y = from.y + (to.y - from.y) * STEP
      next.set(id, { ...person, pointer: { ...to, x, y } })
      frame ??= requestAnimationFrame(step)
    }
    shown = next
    show(next)
  }

  return {
    moveTo(collaborators: Collaborators) {
      target = collaborators
      if (frame === undefined) step()
    },
    stop() {
      if (frame !== undefined) cancelAnimationFrame(frame)
    },
  }
}
