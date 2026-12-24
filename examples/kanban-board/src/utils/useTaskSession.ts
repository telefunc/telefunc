export { useTaskSession }

import { useEffect, useState } from 'react'
import { skipToken, useQuery } from '@tanstack/react-query'
import { Abort } from 'telefunc/client'
import '@telefunc/yjs/client'
import '@telefunc/yjs/awareness'
import type { Awareness } from 'y-protocols/awareness'
import { animalColors, type Peer } from '../board'
import type { Joined } from '../Presence'
import { api } from '../useBoard'

/** Opens a task's `@telefunc/yjs` `Y.Doc`, shows this tab in it, tracks active peers, and sets the board's editing badge. */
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
    peers: usePeers(awareness),
    retry: () => void refetch(),
  }
}

function usePeers(awareness: Awareness | undefined): Peer[] {
  const [peers, setPeers] = useState<Peer[]>([])
  useEffect(() => {
    if (!awareness) return setPeers([])
    const update = () => setPeers(readPeers(awareness))
    update()
    awareness.on('change', update)
    return () => awareness.off('change', update)
  }, [awareness])
  return peers
}

function readPeers(awareness: Awareness): Peer[] {
  const peers: Peer[] = []
  for (const [clientId, state] of awareness.getStates()) {
    if (clientId === awareness.clientID) continue
    const user = (state as { user?: { name?: string; color?: string; ink?: string } } | undefined)?.user
    if (user?.name && user.color && user.ink) {
      peers.push({ id: String(clientId), name: user.name, color: user.color, ink: user.ink })
    }
  }
  return peers
}

function loadErrorMessage(err: Error): string {
  if (err instanceof Abort && typeof err.abortValue === 'string') return err.abortValue
  return "Couldn't open the live editor. Check your connection and try again."
}
