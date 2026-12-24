export { useTaskSession }

import { useEffect } from 'react'
import { skipToken, useQuery } from '@tanstack/react-query'
import { Abort } from 'telefunc/client'
import '@telefunc/yjs/client'
import '@telefunc/yjs/awareness'
import { animalColors } from '../board'
import type { Joined } from '../Presence'
import { api } from '../useBoard'

/** Opens a task's `@telefunc/yjs` `Y.Doc`, shows this tab in it, and sets the board's editing badge. */
function useTaskSession(taskId: string | undefined, joined: Joined | undefined) {
  const me = joined?.me
  // `main.tsx` closes the document once the query cache drops it.
  const {
    data: doc,
    error,
    refetch,
  } = useQuery({
    queryKey: ['task-doc', taskId],
    queryFn: taskId ? () => api.openTask(taskId) : skipToken,
    staleTime: 'static',
    gcTime: 0,
    retry: false,
  })
  // The task opens before the board's room is joined, or without it.
  const awareness = doc && me?.awareness(doc)

  useEffect(() => {
    if (!taskId || !me) return
    me.updatePresence({ editing: { taskId } })
    return () => me.updatePresence({ editing: undefined })
  }, [taskId, me])

  return {
    doc,
    awareness,
    user: me?.identity ? { name: me.identity, ...animalColors(me.identity) } : undefined,
    loadError: error ? loadErrorMessage(error) : undefined,
    retry: () => void refetch(),
  }
}

function loadErrorMessage(err: Error): string {
  if (err instanceof Abort && typeof err.abortValue === 'string') return err.abortValue
  return "Couldn't open the live editor. Check your connection and try again."
}
