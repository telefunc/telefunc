export { onChannelInit }

import { Channel, getContext } from 'telefunc'

type ServerMessage = { type: 'tick'; count: number } | { type: 'echo'; text: string } | { type: 'welcome' }
type ClientMessage = { type: 'ping' | 'context' } | { type: 'echo'; text: string }
type ClientToServer = (msg: ClientMessage) => Promise<string | undefined>
type ServerToClient = (msg: ServerMessage) => void

async function onChannelInit() {
  const chat = new Channel<ClientToServer, ServerToClient>()
  // Names this channel in its close, apart from another page's.
  let lastEcho = ''
  chat.onClose(() => {
    clearInterval(intervalId)
    console.log('[server] channel closed after:', lastEcho)
  })
  chat.onOpen(() => {
    console.log('[server] channel opened')
  })
  let count = 0
  const intervalId = setInterval(() => {
    count++
    chat.send({ type: 'tick', count })
  }, 1000)

  chat.listen(async (msg) => {
    if (msg.type === 'context') {
      await Promise.resolve()
      const { user, onClose, signal } = getContext<{ user?: string }>()
      return typeof onClose === 'function' && signal instanceof AbortSignal ? (user ?? 'unscoped') : 'missing lifecycle'
    }
    console.log('[server] received:', msg)
    if (msg.type === 'echo') {
      lastEcho = msg.text.slice(0, 40)
      chat.send({ type: 'echo', text: msg.text })
    }
    if (msg.type === 'ping') {
      chat.send({ type: 'welcome' })
    }
  })

  return {
    channel: chat.client,
    openingUser: getContext<{ user?: string }>().user,
    serverTime: Date.now(),
  }
}
