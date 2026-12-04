import { expect, test } from 'vitest'
import { ChannelMux, type ServerTransport } from './ChannelMux.js'
import { ServerChannel } from './ServerChannel.js'
import { encode, writeMessageFrame } from '../../wire/frame.js'
import { CHANNEL_TRANSPORT } from '../../constants.js'
import { HEADER } from '../../wire/header.js'

test("a message's PINGs acknowledge the session's channels once", async () => {
  const mux = new ChannelMux()
  const conn = {}
  const transport: ServerTransport<object> = {
    getConnId: () => null,
    type: CHANNEL_TRANSPORT.WS,
    wholeMessages: true,
    sendNow() {},
    bufferedAmount: () => 0,
    close() {},
  }
  mux.onWireOpen(conn, transport)
  const channel = new ServerChannel({ id: crypto.randomUUID() })
  mux.registerChannel(channel)
  await mux.onWireMessage(
    conn,
    encode.reconcile({ sessionId: crypto.randomUUID(), attempt: 1, open: [{ id: channel.id, ix: 0, lastSeq: 0 }] }),
  )
  let acknowledged = 0
  const acknowledge = ServerChannel.prototype._acknowledge
  ServerChannel.prototype._acknowledge = function () {
    acknowledged++
    return acknowledge.call(this)
  }
  try {
    const pings = Array.from({ length: 1000 }, () => encode.ping())
    const message = new Uint8Array(pings.reduce((bytes, ping) => bytes + HEADER + ping.byteLength, 0))
    let at = 0
    for (const [i, ping] of pings.entries()) at = writeMessageFrame(message, at, ping, i < pings.length - 1)
    await mux.onWireMessage(conn, message.subarray(0, at))
  } finally {
    ServerChannel.prototype._acknowledge = acknowledge
  }
  expect(acknowledged).toBe(1)
})
