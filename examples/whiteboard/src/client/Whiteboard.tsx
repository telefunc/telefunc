export { Whiteboard }

import { lazy, Suspense } from 'react'
import { Connection } from './Connection'
import { useSession } from './useSession'

const loadingEditor = import('./Editor')
const Editor = lazy(async () => ({ default: (await loadingEditor).Editor }))

function Whiteboard() {
  const { session, problem, isOpening, reopen } = useSession()
  if (!session && problem) {
    return (
      <div className="message" role="alert">
        <p>{problem}</p>
        <button onClick={reopen} disabled={isOpening}>
          Try again
        </button>
      </div>
    )
  }
  const opening = (
    <p className="message" role="status">
      Opening the board…
    </p>
  )
  if (!session) return opening
  return (
    <Suspense fallback={opening}>
      <Editor session={session} />
      <Connection doc={session.doc} problem={problem} isOpening={isOpening} onReconnect={reopen} />
    </Suspense>
  )
}
