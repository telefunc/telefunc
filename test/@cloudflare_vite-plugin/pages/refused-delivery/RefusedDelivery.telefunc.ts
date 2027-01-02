export { onSubscribe, onReceived, onHold, onRelease }

import { Broadcast } from 'telefunc'
import { heldDeliveries } from './heldDeliveries'

/** By key, then by page: the sessions share an isolate under workerd. */
const received = new Map<string, unknown[]>()

async function onSubscribe(key: string, page: string) {
  const messages: unknown[] = []
  received.set(`${key}:${page}`, messages)
  await Broadcast.subscribe(key, (message) => messages.push(message)).opened
}

async function onReceived(key: string, page: string) {
  const messages = received.get(`${key}:${page}`)
  if (messages === undefined) throw new Error(`Test: page '${page}' subscribed nothing on '${key}'`)
  return messages
}

async function onHold(key: string) {
  heldDeliveries.set(key, Promise.withResolvers())
}

async function onRelease(key: string) {
  heldDeliveries.get(key)?.resolve()
  heldDeliveries.delete(key)
}
