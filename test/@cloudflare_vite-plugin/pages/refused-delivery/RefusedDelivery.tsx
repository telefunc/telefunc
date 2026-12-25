export { RefusedDelivery }

import React, { useEffect, useState } from 'react'
import { onHold, onReceived, onRelease, onSubscribe } from './RefusedDelivery.telefunc'

type RefusedDeliveryState = { subscribed: boolean; held: boolean; received: unknown[] | null }

/** Its server subscribes on the broadcast key `?key=` names, as the page `?page=` names; the Worker publishes to it. */
function RefusedDelivery() {
  const [state, setState] = useState<RefusedDeliveryState>({
    subscribed: false,
    held: false,
    received: null,
  })
  const [hydrated, setHydrated] = useState(false)
  useEffect(() => setHydrated(true), [])
  const param = (name: string) => {
    const value = new URLSearchParams(window.location.search).get(name)
    if (value === null) throw new Error(`Test: the page's URL names no '${name}'`)
    return value
  }

  const subscribe = async () => {
    await onSubscribe(param('key'), param('page'))
    setState((s) => ({ ...s, subscribed: true }))
  }

  const hold = async () => {
    await onHold(param('key'))
    setState((s) => ({ ...s, held: true }))
  }

  const release = async () => {
    await onRelease(param('key'))
    setState((s) => ({ ...s, held: false }))
  }

  const read = async () => {
    const received = await onReceived(param('key'), param('page'))
    setState((s) => ({ ...s, received }))
  }

  return (
    <div id={hydrated ? 'hydrated' : undefined}>
      <h1>Refused delivery</h1>
      <pre id="refused-delivery-state">{JSON.stringify(state)}</pre>
      <button type="button" id="subscribe" onClick={subscribe}>
        Subscribe
      </button>
      <button type="button" id="hold" onClick={hold}>
        Hold the deliveries to this page's session
      </button>
      <button type="button" id="release" onClick={release}>
        Release them
      </button>
      <button type="button" id="read" onClick={read}>
        Read what the server's subscriber got
      </button>
    </div>
  )
}
