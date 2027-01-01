export { useTaskSession }

import { useCallback, useEffect, useMemo, useState, useSyncExternalStore } from 'react'
import { skipToken, useQuery } from '@tanstack/react-query'
import { Abort, NetworkError } from 'telefunc/client'
import '@telefunc/yjs/client'
import type { Joined } from '../Presence'
import { api } from '../useBoard'

/** Opens a task's `@telefunc/yjs` document, shows this tab in it, and sets the board's editing badge. */
function useTaskSession(taskId: string | undefined, joined: Joined | undefined, listedAt: number | undefined) {
  const me = joined?.me
  const open = taskId && listedAt && (() => api.openTask(taskId))
  // `main.tsx` closes the document once the query cache drops it.
  const {
    data: doc,
    error,
    isFetching,
    refetch,
  } = useQuery({
    queryKey: ['task-doc', taskId],
    queryFn: open || skipToken,
    staleTime: 'static',
    gcTime: 0,
    retry: false,
  })

  const onChange = useCallback((callback: () => void) => doc?.onChange(callback) ?? (() => {}), [doc])
  const isClosed = useSyncExternalStore(onChange, () => doc?.isClosed ?? false)
  const [closedWith, setClosedWith] = useState<Error | null>(null)
  useEffect(() => doc?.onClose(setClosedWith), [doc])

  // Undo can put the task back in the list even while this tab is offline.
  useEffect(() => {
    if (listedAt && doc?.isClosed && !closedWith && !error) void refetch({ cancelRefetch: false })
  }, [listedAt, doc, closedWith, error, refetch])

  // The task opens before the board's room is joined, or without it.
  const awareness = useMemo(() => doc?.awareness(me), [doc, me])

  useEffect(() => {
    if (!taskId || !me) return
    me.updatePresence({ editing: { taskId } })
    return () => me.updatePresence({ editing: undefined })
  }, [taskId, me])

  return {
    doc,
    awareness,
    isClosed,
    problem: error ? openErrorMessage(error) : isClosed ? closedMessage(closedWith) : undefined,
    /** Opens it, or opens it again with what was written meanwhile. */
    retry: isClosed && !(closedWith instanceof NetworkError) ? undefined : () => void refetch(),
    isOpening: isFetching,
  }
}

function openErrorMessage(err: Error): string {
  if (err instanceof Abort && typeof err.abortValue === 'string') return err.abortValue
  return "Couldn't open the live editor. Check your connection and try again."
}

function closedMessage(err: Error | null): string {
  if (err instanceof NetworkError) return 'The live editor lost its connection.'
  return 'This task was deleted or reset.'
}
