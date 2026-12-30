export { EndedConnection }

import React, { useEffect, useState } from 'react'
import { onPublish, onRead, onSubscribe } from './EndedConnection.telefunc'

function EndedConnection() {
  const [key] = useState(() => `ended-connection:${Math.random()}`)
  const [state, setState] = useState<Awaited<ReturnType<typeof onRead>> | null>(null)
  const [hydrated, setHydrated] = useState(false)
  useEffect(() => setHydrated(true), [])

  return (
    <div id={hydrated ? 'hydrated' : undefined}>
      <h1>Ended connection</h1>
      <pre id="ended-connection-key">{hydrated && key}</pre>
      <pre id="ended-connection-state">{JSON.stringify(state)}</pre>
      <button type="button" id="subscribe" onClick={async () => setState(await onSubscribe(key))}>
        Subscribe
      </button>
      <button type="button" id="publish" onClick={async () => setState(await onPublish(key, 'after'))}>
        Publish
      </button>
      <button type="button" id="read" onClick={async () => setState(await onRead(key))}>
        Read
      </button>
    </div>
  )
}
