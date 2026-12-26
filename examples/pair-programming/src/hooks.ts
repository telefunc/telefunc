export { useIsConnected, useMembers, useShared, useCode, useCaretLine, caretIndex }

import { useCallback, useSyncExternalStore } from 'react'
import * as Y from 'yjs'
import type { Member } from './member'
import type { Session } from './session'
import { codeOf } from './shared'

function useIsConnected({ me }: Session): boolean {
  return useSyncExternalStore(me.onChange, () => me.isConnected)
}

/** Everyone in the room, yourself included, kept current. */
function useMembers({ room }: Session) {
  return useSyncExternalStore(room.onChange, room.snapshot).participants
}

/** One value of a map in the document, kept current. */
function useShared<T>(map: Y.Map<T>, key: string): T | undefined {
  return useObserved(map, () => map.get(key))
}

/** The code of a problem, kept current. */
function useCode({ doc }: Session, problemId: string): string {
  const code = codeOf(doc, problemId)
  return useObserved(code, () => code.toString())
}

/** The line of `problem` that someone's caret is on, kept current. */
function useCaretLine(session: Session, member: Member, problemId: string): number | undefined {
  const { doc, me } = session
  const awareness = me.awareness(doc)
  const subscribe = useCallback(
    (onChange: () => void) => {
      awareness.on('change', onChange)
      return () => awareness.off('change', onChange)
    },
    [awareness],
  )
  return useSyncExternalStore(subscribe, () => {
    const index = caretIndex(session, member, problemId)
    if (index === undefined) return
    return codeOf(doc, problemId).toString().slice(0, index).split('\n').length
  })
}

/** Where in the code of a problem someone's caret is. */
function caretIndex({ doc, me }: Session, member: Member, problemId: string): number | undefined {
  const cursor = me.awareness(doc).getStates().get(member.author)?.cursor
  if (!cursor) return
  const head = Y.createRelativePositionFromJSON(cursor.head)
  const position = Y.createAbsolutePositionFromRelativePosition(head, doc)
  if (position?.type === codeOf(doc, problemId)) return position.index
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
