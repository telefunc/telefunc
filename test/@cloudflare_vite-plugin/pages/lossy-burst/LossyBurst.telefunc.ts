export { onSubscribe, onReceived, onHold, onRelease }

import { Broadcast } from 'telefunc'
import { heldDeliveries } from './heldDeliveries'

/** By key, then by page, the index of each message received: the sessions share an isolate under workerd. */
const received = new Map<string, number[]>()

async function onSubscribe(key: string, page: string) {
  const indexes: number[] = []
  received.set(`${key}:${page}`, indexes)
  Broadcast.subscribe<{ index: number }>(key, ({ index }) => indexes.push(index))
}

async function onReceived(key: string, page: string) {
  const indexes = received.get(`${key}:${page}`)
  if (indexes === undefined) throw new Error(`Test: page '${page}' subscribed nothing on '${key}'`)
  return indexes
}

async function onHold(key: string) {
  heldDeliveries.set(key, Promise.withResolvers())
}

async function onRelease(key: string) {
  heldDeliveries.get(key)?.resolve()
}
