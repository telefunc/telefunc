export { Whiteboard }

import { lazy, Suspense } from 'react'
import { useSession } from './useSession'

const loadingEditor = import('./Editor')
const Editor = lazy(async () => ({ default: (await loadingEditor).Editor }))

function Whiteboard() {
  const { session, error } = useSession()
  const message = (
    <p className="message" role="status">
      {error ?? 'Opening the board…'}
    </p>
  )
  if (!session) return message
  return (
    <Suspense fallback={message}>
      <Editor session={session} />
    </Suspense>
  )
}
