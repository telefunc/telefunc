// A wire past what the server holds for it ends no more than what went past: a page that doesn't take what the server
// sends loses its wire, and its channels attach again on the next; a channel that sends past its window ends alone; a
// flood of the wire's own frames ends the session.

import { expect, test, vi } from 'vitest'
import { config } from '../../../node/server/serverConfig.js'
import { getGlobalObject } from '../../../utils/getGlobalObject.js'
import { CHANNEL_TRANSPORT, CREDIT_MSG_WINDOW_MAX, WIRE_RECV_BACKLOG_BASE_FRAMES } from '../../constants.js'
import { decode, encode, isOneFrame, messageFrames, type DecodedFrame } from '../../wire/frame.js'
import { TAG, WIRE_ERROR_CODE } from '../../wire/tags.js'
import type { ReconcileOpenEntry } from '../../wire/payloads.js'
import { ChannelOverflowError } from '../channelErrors.js'
import { ChannelMux, type ServerEnd, type ServerTransport } from './ChannelMux.js'
import { ServerChannel } from './ServerChannel.js'

config.channel = { maxMemory: '8m' }

/** What the ledger holds in all (`channelMemory.ts`). */
const ledger = getGlobalObject('channelMemory.ts', { total: 0 })

/** A WebSocket's wire on `mux`, whose socket holds `buffered` bytes the page hasn't read. */
function socketWire(mux: ChannelMux) {
  const conn = {}
  const sent: DecodedFrame[] = []
  const ends: ServerEnd[] = []
  const socket = { buffered: 0 }
  const transport: ServerTransport<object> = {
    getConnId: () => null,
    type: CHANNEL_TRANSPORT.WS,
    wholeMessages: true,
    sendNow: (_conn, message) => {
      for (const frame of isOneFrame(message) ? [message] : messageFrames(message)) sent.push(decode(frame))
    },
    bufferedAmount: () => socket.buffered,
    close: (_conn, end) => ends.push(end),
  }
  mux.onWireOpen(conn, transport)
  return {
    socket,
    ends,
    deliver: (frame: Uint8Array<ArrayBuffer>) => mux.onWireMessage(conn, frame),
    /** The indexes the last RECONCILED attached. */
    attached: () => {
      const reconciled = sent.filter((frame) => frame.tag === TAG.RECONCILED).at(-1)
      return reconciled?.tag === TAG.RECONCILED ? reconciled.payload.open.map(({ ix }) => ix) : undefined
    },
  }
}

function registered(mux: ChannelMux, count: number) {
  return Array.from({ length: count }, () => {
    const channel = new ServerChannel<string, string>()
    mux.registerChannel(channel)
    return channel
  })
}

async function reconcile(mux: ChannelMux, channels: ServerChannel<string, string>[], sessionId: string, attempt = 1) {
  const wire = socketWire(mux)
  // A reopen names its channels as ones the page holds, not as initial ones.
  const open = channels.map(({ id }, ix): ReconcileOpenEntry => {
    return attempt === 1 ? { id, ix, lastSeq: 0, initial: true } : { id, ix, lastSeq: 0 }
  })
  await wire.deliver(encode.reconcile({ sessionId, attempt, open }))
  return wire
}

test("a page that doesn't take what the server sends has its wire dropped as a loss, and its channels attach again on the next", async () => {
  const mux = new ChannelMux()
  const [channel] = registered(mux, 1) as [ServerChannel<string, string>]
  const sessionId = crypto.randomUUID()
  const first = await reconcile(mux, [channel], sessionId)
  /** What the ledger holds but for the channel's own. */
  const beyondChannel = () => ledger.total - channel._memory.heldBytes
  const before = beyondChannel()
  first.socket.buffered = 2 ** 19
  void channel.send('held by the ledger for the wire')
  expect(beyondChannel() - before).toBeGreaterThan(2 ** 18)
  // Past `maxMemory`: the ledger has no room for what the socket holds.
  first.socket.buffered = 16 * 2 ** 20
  void channel.sendBinary(new Uint8Array(2 ** 20))
  await vi.waitFor(() => expect(first.ends).toEqual([{ how: 'transient', refusal: null }]))
  expect(beyondChannel()).toBe(before)
  expect(channel.isClosed).toBe(false)

  const second = await reconcile(mux, [channel], sessionId, 2)
  await vi.waitFor(() => expect(second.attached()).toEqual([0]))
  expect(second.ends).toEqual([])
  expect(channel.isClosed).toBe(false)
})

test("a channel that sends past its window while the server handles what came before ends alone, and its session's other channels attach again on the next wire", async () => {
  const mux = new ChannelMux()
  const [healthy, flooding] = registered(mux, 2) as [ServerChannel<string, string>, ServerChannel<string, string>]
  const sessionId = crypto.randomUUID()
  const first = await reconcile(mux, [healthy, flooding], sessionId)
  // What the wire may have unhandled with two channels, all of it on the second, then one more.
  const past = WIRE_RECV_BACKLOG_BASE_FRAMES + 2 * CREDIT_MSG_WINDOW_MAX
  for (let seq = 1; seq <= past + 1; seq++) void first.deliver(encode.text(1, '0', seq))
  expect(first.ends).toEqual([
    {
      how: 'transient',
      refusal: expect.objectContaining({ kind: 'frames', channel: 1, cause: WIRE_ERROR_CODE.OVERFLOW }),
    },
  ])
  expect(await flooding.closed).toBeInstanceOf(ChannelOverflowError)
  expect(healthy.isClosed).toBe(false)

  const second = await reconcile(mux, [healthy], sessionId, 2)
  await vi.waitFor(() => expect(second.attached()).toEqual([0]))
  expect(healthy.isClosed).toBe(false)
})

test("a flood of the wire's own frames while the server handles what came before ends the session", async () => {
  const mux = new ChannelMux()
  const channels = registered(mux, 2)
  const first = await reconcile(mux, channels, crypto.randomUUID())
  const past = WIRE_RECV_BACKLOG_BASE_FRAMES + 2 * CREDIT_MSG_WINDOW_MAX
  for (let i = 0; i <= past; i++) void first.deliver(encode.ping())
  expect(first.ends).toEqual([
    {
      how: 'receiveBudget',
      refusal: expect.objectContaining({ kind: 'frames', channel: undefined, cause: WIRE_ERROR_CODE.RECEIVE_BUDGET }),
    },
  ])
  for (const channel of channels) expect(await channel.closed).toBeInstanceOf(ChannelOverflowError)
})
