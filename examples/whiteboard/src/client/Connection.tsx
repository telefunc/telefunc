export { Connection }

import { useSyncExternalStore } from 'react'
import type { Session } from './useSession'

type Props = {
  doc: Session['doc']
  /** Why the board couldn't be opened again. */
  problem: string | undefined
  isOpening: boolean
  onReconnect: () => void
}

/** Says so while the page is offline. Telefunc reconnects by itself for a minute, and then the board closes. */
function Connection({ doc, problem, isOpening, onReconnect }: Props) {
  const isConnected = useSyncExternalStore(doc.onChange, () => doc.isConnected)
  const isClosed = useSyncExternalStore(doc.onChange, () => doc.isClosed)
  if (isConnected) return null
  return (
    <div id="connection" className="excalidraw" role="status">
      <div className="Island">
        {!isClosed && 'You’re offline. What you draw is sent when you’re back.'}
        {isClosed && (problem ?? 'The connection was lost. What you draw is sent once you reconnect.')}
        {isClosed && (
          <button className="primary" onClick={onReconnect} disabled={isOpening}>
            Reconnect
          </button>
        )}
      </div>
    </div>
  )
}
