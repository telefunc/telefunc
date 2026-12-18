export { useTaskSession }
export type { LiveSession }

import { useEffect, useRef, useState } from 'react'
import { Abort, close } from 'telefunc/client'
import '@telefunc/yjs/client'
import type * as Y from 'yjs'
import type { Awareness } from 'y-protocols/awareness'
import { animalColors, type Peer } from '../board'
import type { Joined } from '../Presence'
import { api } from '../useBoard'

type LiveSession = { doc: Y.Doc; awareness: Awareness }

/** Opens a task's `@telefunc/yjs` `Y.Doc` + `Awareness`, tracks active peers, and sets the board's editing badge. */
function useTaskSession(taskId: string | undefined, joined: Joined | undefined) {
  const identityRef = useRef(joined?.me.identity)
  identityRef.current = joined?.me.identity
  const [session, setSession] = useState<LiveSession>()
  const [loadError, setLoadError] = useState<string>()
  const [retryKey, setRetryKey] = useState(0)
  const [peers, setPeers] = useState<Peer[]>([])

  // Keyed on `taskId` and explicit retry only so a late Room join never resets unsaved edits.
  useEffect(() => {
    if (!taskId) return
    let cancelled = false
    let opened: LiveSession | undefined
    let stopPeers: (() => void) | undefined
    setSession(undefined)
    setLoadError(undefined)
    setPeers([])
    async function open() {
      try {
        const result = await api.openTask({ id: taskId!, user: identityRef.current ?? undefined })
        if (cancelled) {
          void close(result)
          return
        }
        opened = result
        setSession(result)
        const syncPeers = () => setPeers(readPeers(result.awareness))
        syncPeers()
        result.awareness.on('change', syncPeers)
        stopPeers = () => result.awareness.off('change', syncPeers)
      } catch (err) {
        if (!cancelled) {
          setLoadError(
            err instanceof Abort && typeof err.abortValue === 'string'
              ? err.abortValue
              : "Couldn't open the live editor. Check your connection and try again.",
          )
        }
      }
    }
    void open()
    return () => {
      cancelled = true
      stopPeers?.()
      if (opened) void close(opened)
    }
  }, [taskId, retryKey])

  // Announce the card editing badge on the board room and align caret identity if the room connects later.
  useEffect(() => {
    if (!taskId || !joined) return
    joined.me.updatePresence({ editing: { taskId } })
    const name = joined.me.identity
    if (session && name && (session.awareness.getLocalState()?.user as { name?: string } | undefined)?.name !== name) {
      session.awareness.setLocalStateField('user', { name, ...animalColors(name) })
    }
    return () => joined.me.updatePresence({ editing: undefined })
  }, [taskId, joined, session])

  return { session, loadError, peers, retry: () => setRetryKey((k) => k + 1) }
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
