import { expect, it, onTestFinished } from 'vitest'
import { config } from 'telefunc'
import { createRequestContext } from '../../../telefunc/dist/node/server/context/requestContext.js'
import { serializeTelefunctionResult } from '../../../telefunc/dist/node/server/runTelefunc/serializeTelefunctionResult.js'
import { getGlobalObject } from '../../../telefunc/dist/utils/getGlobalObject.js'
import { getChannelMux } from '../../../telefunc/dist/wire-protocol/channel/server/ChannelMux.js'
import { ServerBroadcastEnd } from '../../../telefunc/dist/wire-protocol/channel/server/ServerBroadcastEnd.js'
import { IndexedPeer } from '../../../telefunc/dist/wire-protocol/channel/server/ServerReplay.js'
import { decode, encode, type ChannelFrame } from '../../../telefunc/dist/wire-protocol/wire/frame.js'
import { ServerChannel } from '../../../telefunc/dist/wire-protocol/channel/server/ServerChannel.js'
import { Room } from '../index.js'

config.channel = { maxMemory: '2m', maxChannelMemory: '2m' }

it('releases eight 250 KB DMs sent to Room members before they are returned to a page', async () => {
  const ledger = getGlobalObject('channelMemory.ts', { total: 0, accounts: new Set() })
  const mux = getChannelMux()
  const room = await Room.getOrCreate('held-dm')
  onTestFinished(async () => {
    await Room.close(room.id)
  })
  const alice = await room.join({ meta: { name: 'alice' } })
  const message = 'X'.repeat(250_000)

  for (let i = 0; i < 8; i++) {
    const bob = await room.join({ meta: { name: 'bob-' + i } })
    await alice.send(bob, message)
    const request = new Request('http://localhost/_telefunc?session=s' + i, { method: 'POST' })
    serializeTelefunctionResult({
      telefunctionName: 'onJoin',
      telefuncFilePath: '/test.telefunc.ts',
      context: {},
      requestContext: createRequestContext(request),
      streamTransport: 'binary-inline',
      useNodeStream: false,
      serverConfig: { log: { shieldErrors: { dev: false, prod: false } } },
      telefunctionReturn: bob,
      telefunctionAborted: false,
    })
    const end = [...mux['channels'].values()].at(-1)?.channel
    if (!(end instanceof ServerBroadcastEnd)) throw new Error('Expected a Room participant channel')
    try {
      const body = end.newestUnhanded
      const replay = end._replayBuffer
      if (!body || !replay) throw new Error('Expected a DM held for first attach')
      expect(body.refs).toBe(1)
      expect(ledger.total).toBe(body.heldBytes)

      attachPage(end)
      expect(replay.getAfter(0).includes(body.frame)).toBe(true)
      end._dispatchFrame(decode(encode.window(0, 1024 * 1024, replay.seq)) as ChannelFrame)
      expect(body.refs).toBe(0)
      expect(end._memory.heldBytes).toBe(0)
      expect(ledger.total).toBe(0)
      expect(end.isClosed).toBe(false)
    } finally {
      end._onPeerGone(new Error('Page left'))
    }
    expect(ledger.total).toBe(0)
    expect(ledger.accounts.size).toBe(0)
  }

  const channel = new ServerChannel()
  channel._registerChannel()
  try {
    const send = channel.send('x'.repeat(400_000))
    attachPage(channel)
    await expect(send).resolves.toBeUndefined()
  } finally {
    channel._onPeerGone(new Error('Page left'))
  }
  expect(ledger.total).toBe(0)
  expect(ledger.accounts.size).toBe(0)
})

function attachPage(channel: ServerChannel): void {
  const replay = channel._replayBuffer
  if (!replay) throw new Error('Expected a replay for the registered channel')
  const peer = new IndexedPeer({
    sender: {
      send() {},
      sendPublish() {},
      carry() {},
      bufferedAmount: () => 0,
      behindAfter: () => Infinity,
      deliveredBefore: () => 0,
      terminate() {},
      sendWait: () => ({ waitNow: () => 0, longestWaitSince: () => 0 }),
      waitingPublishes: () => 0,
      dropWaitingPublishes() {},
      dropUngiven: () => 0,
      dropWaitingFrom() {},
    },
    index: 0,
    replay,
  })
  channel._attachPeer(peer)
}
