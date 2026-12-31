export { glidePointers }

import type { Collaborator, SocketId } from '@excalidraw/excalidraw/types'
import { glide } from './glide'

type Collaborators = Map<SocketId, Collaborator>

/** Moves people's pointers at display rate, as their positions arrive about 30 times a second. */
function glidePointers(show: (collaborators: Collaborators) => void) {
  let target: Collaborators = new Map()
  let shown: Collaborators = new Map()
  const motion = glide(step)

  function step(share: number) {
    let moving = false
    const next: Collaborators = new Map()
    for (const [id, person] of target) {
      const from = shown.get(id)?.pointer
      const to = person.pointer
      if (share === 1 || from === undefined || to === undefined || Math.hypot(to.x - from.x, to.y - from.y) < 0.5) {
        next.set(id, person)
        continue
      }
      const x = from.x + (to.x - from.x) * share
      const y = from.y + (to.y - from.y) * share
      next.set(id, { ...person, pointer: { ...to, x, y } })
      moving = true
    }
    shown = next
    show(next)
    return moving
  }

  return {
    moveTo(collaborators: Collaborators) {
      target = collaborators
      motion.start()
    },
    stop: motion.stop,
  }
}
