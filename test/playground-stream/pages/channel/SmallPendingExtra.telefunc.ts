export { onBroadcastKeys, onUnreadSends, onKeptUpload, onUnreadEventStream, onHello, onLossyAttach }

import { Channel, BroadcastChannel, ChannelPageLeftError } from 'telefunc'
import { cleanupState } from '../../cleanup-state'
import { forgetServerAction, onServerAction } from '../../server-actions'
import { watchChannelMemory, channelMemoryHeld } from '../../channel-memory'

/** Two broadcasts of keys of their own. Once the page asks, a publish on the first larger than the server may hold,
 *  then a small one on the second. */
async function onBroadcastKeys() {
  const first = new BroadcastChannel<string>({ key: `keys-first:${crypto.randomUUID()}` })
  const second = new BroadcastChannel<string>({ key: `keys-second:${crypto.randomUUID()}` })
  const control = new Channel<(msg: 'publish') => string, never>()
  control.listen(async () => {
    const oversized = first.publishBinary(new Uint8Array(8 * 1024 * 1024)).then(
      () => 'published',
      (err: Error) => err.name,
    )
    void second.publish('after the oversized publish')
    return oversized
  })
  return { first, second, control: control.client }
}

/** The pages' channels the server sends to on the test's `unreadSends` action, each with how its sends ended. */
const unread: { channel: Channel<never, string>; outcomes: Record<string, number> }[] = []

/** A channel the server sends 340 messages of 15 KiB on, unawaited, once the test runs `unreadSends`; then the test's
 *  `unreadSendsPeak` puts the most the server's channel memory held meanwhile in `cleanupState.unreadSendsPeak`. */
async function onUnreadSends() {
  const channel = new Channel<never, string>()
  unread.push({ channel, outcomes: {} })
  onServerAction('unreadSends', sendToUnread, { once: false })
  return channel.client
}

function sendToUnread() {
  const peak = watchChannelMemory()
  const pages = unread.splice(0)
  onServerAction(
    'unreadSendsPeak',
    () => {
      cleanupState.unreadSendsPeak = JSON.stringify({ ...peak(), outcomes: pages.map(({ outcomes }) => outcomes) })
    },
    { once: false },
  )
  onServerAction('unreadSendsGone', () => {
    forgetServerAction('unreadSendsPeak')
    for (const { channel } of pages) endChannelForPageDeparture(channel)
  })
  const text = 'x'.repeat(15 * 1024)
  for (const { channel, outcomes } of pages) {
    const count = (outcome: string) => void (outcomes[outcome] = (outcomes[outcome] ?? 0) + 1)
    // The server may already have ended a channel whose page reads nothing.
    if (channel.isClosed) {
      count('closed')
      continue
    }
    for (let i = 0; i < 340; i++)
      void channel.send(text).then(
        () => count('sent'),
        (err: Error) => count(err.name),
      )
  }
}

async function onKeptUpload(first: File, second: File, third: File) {
  const reader = first.stream().getReader()
  try {
    const { value } = await reader.read()
    if (!value?.length || value.length >= first.size) throw new Error('expected a partial read of the first file')
    await reader.cancel()
  } finally {
    reader.releaseLock()
  }
  const secondBytes = new Uint8Array(await second.arrayBuffer())
  const secondResult =
    secondBytes.length === 768 * 1024 && secondBytes.every((byte, i) => byte === i % 251)
      ? 'bytes match'
      : `read ${secondBytes.length} bytes`
  const thirdResult = `read ${(await third.arrayBuffer()).byteLength} bytes`
  const channel = new Channel<(msg: 'answer' | 'second' | 'third') => string, never>()
  channel.listen((msg) => {
    if (msg === 'answer') return 'x'.repeat(512 * 1024)
    return msg === 'second' ? secondResult : thirdResult
  })
  return channel.client
}

/** A channel for a page of the test's own, which reads nothing of its event stream. How it ends goes in
 *  `cleanupState.unreadEventStream_<id>`; the test's `channelMemory` action puts what the server's channel memory holds,
 *  and the most it held since this call, in `cleanupState.channelMemory`. */
async function onUnreadEventStream() {
  const channel = new Channel<never, never>()
  const id = channel.id
  const peak = watchChannelMemory()
  channel.onClose((err) => void (cleanupState[`unreadEventStream_${id}`] = err ? err.name : 'clean'))
  onServerAction(
    'channelMemory',
    () => void (cleanupState.channelMemory = JSON.stringify({ ...peak(), total: channelMemoryHeld() })),
    { once: false },
  )
  return { channel: channel.client, channelId: id }
}

async function onHello() {
  return 'hello'
}

/** An ordinary channel whose first two lossy sends cannot both fit before the page confirms receipt. */
async function onLossyAttach(bytes: number) {
  const channel = new Channel<never, string>()
  const { id } = channel
  const prefix = `lossyAttach_${id}_`
  onServerAction(prefix + 'first', () => {
    void channel.send('start')
    void channel.sendBinary(new Uint8Array(bytes).fill(1), { lossy: true })
  })
  onServerAction(prefix + 'second', () => {
    void channel.sendBinary(new Uint8Array(bytes).fill(2), { lossy: true })
  })
  onServerAction(prefix + 'follow-up', () => {
    void channel.send('after-attach')
  })
  onServerAction(prefix + 'page-left', () => {
    for (const action of ['first', 'second', 'follow-up']) forgetServerAction(prefix + action)
    endChannelForPageDeparture(channel)
  })
  return { channel: channel.client, id }
}

function endChannelForPageDeparture(channel: Channel<never, string>) {
  if (!('_onPeerGone' in channel) || typeof channel._onPeerGone !== 'function') {
    throw new Error('Expected a server channel')
  }
  channel._onPeerGone(new ChannelPageLeftError())
}
