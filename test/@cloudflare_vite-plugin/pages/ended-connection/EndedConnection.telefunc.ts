export { onSubscribe, onPublish, onRead }

import { Broadcast, config } from 'telefunc'

/** A key's subscriber in this session: what it got, and the losses it was told of. */
type Subscriber = { received: string[]; reported: string[] }
const subscribers = new Map<string, Subscriber>()

async function onSubscribe(key: string) {
  config.broadcast.onDeliveryLost = ({ key, reason }) => {
    subscribers.get(key)?.reported.push(reason)
  }
  const subscriber: Subscriber = { received: [], reported: [] }
  subscribers.set(key, subscriber)
  await Broadcast.subscribe<string>(key, (message) => subscriber.received.push(message)).opened
  return onRead(key)
}

async function onPublish(key: string, message: string) {
  await Broadcast.publish(key, message)
  return onRead(key)
}

async function onRead(key: string) {
  return subscribers.get(key) ?? { received: [], reported: [] }
}
