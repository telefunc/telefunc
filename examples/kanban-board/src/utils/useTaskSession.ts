export { useTaskSession }

import { useEffect, useState } from 'react'
import { skipToken, useQuery } from '@tanstack/react-query'
import { Abort } from 'telefunc/client'
import '@telefunc/yjs/client'
import type { Awareness } from 'y-protocols/awareness'
import { animalColors, type Peer } from '../board'
import type { Joined } from '../Presence'
import { api } from '../useBoard'

/** Opens a task's `@telefunc/yjs` `Y.Doc` + `Awareness`, tracks active peers, and sets the board's editing badge. */
function useTaskSession(taskId: string | undefined, joined: Joined | undefined) {
  const name = joined?.me.identity ?? undefined
  // `main.tsx` closes the session once the query cache drops it.
  const {
    data: session,
    error,
    refetch,
  } = useQuery({
    queryKey: ['task-doc', taskId],
    queryFn: taskId ? () => api.openTask({ id: taskId, user: name }) : skipToken,
    staleTime: 'static',
    gcTime: 0,
    retry: false,
  })
  const awareness = session?.awareness

  useEffect(() => {
    if (!taskId || !joined) return
    joined.me.updatePresence({ editing: { taskId } })
    return () => joined.me.updatePresence({ editing: undefined })
  }, [taskId, joined])

  // The board's room may connect after the task has opened.
  useEffect(() => {
    if (awareness && name && awareness.getLocalState()?.user?.name !== name) {
      awareness.setLocalStateField('user', { name, ...animalColors(name) })
    }
  }, [awareness, name])

  return {
    session,
    loadError: error ? loadErrorMessage(error) : undefined,
    peers: usePeers(awareness),
    retry: () => void refetch(),
  }
}

function usePeers(awareness: Awareness | undefined): Peer[] {
  const [peers, setPeers] = useState<Peer[]>([])
  useEffect(() => {
    if (!awareness) return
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
