export { useOthersDrags, dragsOf }

import { useEffect, useState } from 'react'
import { STATUSES, type Drag, type Task } from '../board'
import type { Joined } from '../Presence'

/** A drag that ended for who made it, while this page still waits for the saved place. */
type Shown = Drag & { isSaved?: boolean }

/** The cards that the others hold, and those they dropped until `tasks` has them where they are. */
function useOthersDrags(joined: Joined | undefined, tasks: Task[], refetch: () => Promise<unknown>) {
  const [drags, setDrags] = useState<ReadonlyMap<string, Shown>>(new Map())

  useEffect(() => {
    if (!joined) return setDrags(new Map())
    return joined.room.onPresence((entries) => {
      const told = new Map<string, Shown>()
      for (const { participant, state } of entries) {
        if (participant.id === joined.me.id || !participant.isConnected) continue
        for (const drag of dragsOf(state)) told.set(drag.id, drag)
      }
      setDrags((shown) => {
        for (const [id, drag] of shown) {
          if (!drag.grab && !told.has(id)) told.set(id, { ...drag, isSaved: true })
        }
        if (isSame(shown, told)) return shown
        return told
      })
    })
  }, [joined])

  useEffect(() => {
    for (const drag of drags.values()) if (drag.isSaved) void letGo(drag)

    async function letGo(drag: Shown) {
      const task = tasks.find(({ id }) => id === drag.id)
      if (task?.status !== drag.status || task.position !== drag.position) await refetch()
      setDrags((shown) => {
        if (shown.get(drag.id) !== drag) return shown
        const rest = new Map(shown)
        rest.delete(drag.id)
        return rest
      })
    }
  }, [drags])

  return drags
}

/** What is right of them: a page can send anything as its presence. */
function dragsOf({ drags }: { drags?: readonly Drag[] }): Drag[] {
  if (!Array.isArray(drags)) return []
  return drags.filter((drag) => STATUSES.includes(drag?.status) && Number.isFinite(drag.position))
}

function isSame(a: ReadonlyMap<string, Shown>, b: ReadonlyMap<string, Shown>): boolean {
  if (a.size !== b.size) return false
  for (const [id, drag] of b) {
    const old = a.get(id)
    if (old?.status !== drag.status || old.position !== drag.position) return false
    if (Boolean(old.grab) !== Boolean(drag.grab) || old.isSaved !== drag.isSaved) return false
  }
  return true
}
