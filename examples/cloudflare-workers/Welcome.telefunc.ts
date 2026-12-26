export { onLoad, onClock }

import { Channel } from 'telefunc'

async function onLoad(name: string) {
  return `Welcome ${name}`
}

async function onClock() {
  const channel = new Channel<never, (time: number) => void>()
  const timer = setInterval(() => channel.send(Date.now()), 1000)
  channel.onClose(() => clearInterval(timer))
  return channel.client
}
