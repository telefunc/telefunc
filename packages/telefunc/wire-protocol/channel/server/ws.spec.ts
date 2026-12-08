import type { Message, Peer } from 'crossws'
import { expect, test, vi } from 'vitest'

import { WIRE_VERSION, WS_CLOSE_PAGE_LEFT } from '../../constants.js'
import { encode, isOneFrame, messageFrames } from '../../wire/frame.js'
import { TAG } from '../../wire/tags.js'
import { ChannelPageLeftError } from '../channelErrors.js'
import { getChannelMux } from './ChannelMux.js'
import { ServerChannel } from './ServerChannel.js'
import { getTelefuncChannelOptions } from './ws.js'

test("a WebSocket its page closes for good ends the page's session; one that drops keeps it for the reconnect", async () => {
  const reconciled = new Set<Peer>()
  const { hooks } = getTelefuncChannelOptions({
    send: (peer, frame) => {
      const frames = isOneFrame(frame) ? [frame] : messageFrames(frame)
      if (frames.some((f) => f[0] === TAG.RECONCILED)) reconciled.add(peer)
    },
  })
  /** A page's WebSocket whose session holds `channel`, once the server answered its RECONCILE. */
  async function openSession() {
    const channel = new ServerChannel()
    getChannelMux().registerChannel(channel)
    const peer = { request: new Request(`http://test.local/_telefunc?wire=${WIRE_VERSION}`) } as Peer
    hooks.open(peer)
    const open = [{ id: channel.id, ix: 0, lastSeq: 0, initial: true as const }]
    const reconcile = encode.reconcile({ sessionId: crypto.randomUUID(), attempt: 1, open })
    hooks.message(peer, { uint8Array: () => reconcile } as Message)
    await vi.waitFor(() => expect(reconciled.has(peer)).toBe(true))
    return { peer, channel }
  }

  const left = await openSession()
  hooks.close(left.peer, { code: WS_CLOSE_PAGE_LEFT })
  expect(await left.channel.closed).toEqual(new ChannelPageLeftError())

  const dropped = await openSession()
  hooks.close(dropped.peer, { code: 1001 })
  expect(dropped.channel.isClosed).toBe(false)
})
