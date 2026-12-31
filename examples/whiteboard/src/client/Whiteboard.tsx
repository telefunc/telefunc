export { Whiteboard }

import { lazy, Suspense, useSyncExternalStore } from 'react'
import { Connection, Unavailable } from './RoomBar'
import { startNewBoard, useSession, type Session } from './useSession'

const loadingEditor = import('./Editor')
const Editor = lazy(async () => ({ default: (await loadingEditor).Editor }))

function Whiteboard() {
  const { session, problem, isOpening, reopen, invalid } = useSession()
  if (invalid) return <Unavailable start={startNewBoard} />
  const opening = (
    <div className="opening">
      <img src="/telefunc.svg" width="36" height="36" alt="Opening…" />
    </div>
  )
  if (!session) {
    if (problem) return <Unavailable message={problem} start={startNewBoard} retry={reopen} busy={isOpening} />
    return opening
  }
  return (
    <Suspense fallback={opening}>
      <Editor session={session} />
      <Status doc={session.doc} problem={problem} isOpening={isOpening} reopen={reopen} />
    </Suspense>
  )
}

type StatusProps = { doc: Session['doc']; problem?: string; isOpening: boolean; reopen: () => void }

function Status({ doc, problem, isOpening, reopen }: StatusProps) {
  const isConnected = useSyncExternalStore(doc.onChange, () => doc.isConnected)
  const isClosed = useSyncExternalStore(doc.onChange, () => doc.isClosed)
  if (isConnected) return null
  if (isClosed) return <Connection retry={reopen} busy={isOpening} message={problem ?? 'Connection lost'} />
  return <Connection />
}
