export { useIsConnected, useIsClosed, useMembers, useShared, useCode, useLines }

import { useCallback, useEffect, useState, useSyncExternalStore } from 'react'
import type * as Y from 'yjs'
import type { Session } from './session'
import { codeOf } from './shared'

function useIsConnected({ doc }: Session): boolean {
  return useSyncExternalStore(doc.onChange, () => doc.isConnected)
}

/** Whether the connection was lost for so long that the page has to join again. */
function useIsClosed({ doc }: Session): boolean {
  return useSyncExternalStore(doc.onChange, () => doc.isClosed)
}

/** Everyone in the room, yourself included, kept current. */
function useMembers({ room }: Session) {
  return useSyncExternalStore(room.onChange, room.snapshot).participants
}

/** One value of a map in a document, kept current. */
function useShared<T>(map: Y.Map<T>, key: string): T | undefined {
  return useObserved(map, () => map.get(key))
}

/** The code of a problem, kept current. */
function useCode({ doc }: Session, problemId: string): string {
  const code = codeOf(doc, problemId)
  return useObserved(code, () => code.toString())
}

/** The line of a problem that each person is on, by their id. */
function useLines({ room }: Session, problemId: string): ReadonlyMap<string, number> {
  const [lines, setLines] = useState<ReadonlyMap<string, number>>(new Map())
  useEffect(() => {
    return room.onPresence((people) => {
      const next = new Map<string, number>()
      for (const { participant, state } of people) {
        if (state.place?.problemId === problemId) next.set(participant.id, state.place.line)
      }
      setLines((previous) => {
        if (previous.size !== next.size) return next
        for (const [id, line] of next) {
          if (previous.get(id) !== line) return next
        }
        return previous
      })
    })
  }, [room, problemId])
  return lines
}

function useObserved<T>(shared: Y.AbstractType<any>, read: () => T): T {
  const subscribe = useCallback(
    (onChange: () => void) => {
      shared.observe(onChange)
      return () => shared.unobserve(onChange)
    },
    [shared],
  )
  return useSyncExternalStore(subscribe, read)
}
