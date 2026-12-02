import { afterEach, beforeEach, expect, test } from 'vitest'
import { defined } from '../../defined.fixture.js'

import { decode, encode } from '../../wire/frame.js'
import { SocketSender } from '../../wire/SocketSender.js'
import { TAG } from '../../wire/tags.js'
import type { ReceivedFrame } from './pairPublishes.js'
import type { TransportOwner } from './WireLifecycle.js'
import { WsTransport } from './WsTransport.js'

/** The page's native `WebSocket`, which the test opens and hands the server's messages. */
class FakeWebSocket {
  static OPEN = 1
  static last: FakeWebSocket | null = null
  onopen: (() => void) | null = null
  onclose: ((ev: { code: number; reason: string }) => void) | null = null
  onerror: (() => void) | null = null
  onmessage: ((ev: { data: ArrayBuffer }) => void) | null = null
  binaryType = 'blob'
  readyState = 0

  constructor(_url: string) {
    FakeWebSocket.last = this
  }
  send(_message: Uint8Array): void {}
  close(): void {
    if (this.readyState === 3) return
    this.readyState = 3
    this.onclose?.({ code: 1000, reason: '' })
  }
  open(): void {
    this.readyState = 1
    this.onopen?.()
  }
  /** Server→page on this socket. */
  deliver(message: Uint8Array): void {
    this.onmessage?.({ data: message.slice().buffer })
  }
}

const realWebSocket = globalThis.WebSocket
let transport: WsTransport | null = null

beforeEach(() => {
  ;(globalThis as unknown as { WebSocket: unknown }).WebSocket = FakeWebSocket
})
afterEach(() => {
  transport?.dispose()
  transport = null
  ;(globalThis as unknown as { WebSocket: unknown }).WebSocket = realWebSocket
})

/** An open WebSocket wire, with what it hands its connection. */
function openWire() {
  const frames: ReceivedFrame[] = []
  const owned = { headroom: 0 }
  const owner: TransportOwner = {
    onTransportOpen: () => {},
    onTransportAnswered: () => {},
    onTransportPong: () => {},
    onTransportReconciledPiece: () => {},
    onTransportFrame: (frame) => frames.push(frame),
    onTransportHeadroom: () => owned.headroom++,
    onTransportClosed: () => {},
  }
  transport = new WsTransport({ telefuncUrl: 'http://test.local/_telefunc', owner })
  transport.start()
  const ws = defined(FakeWebSocket.last)
  ws.open()
  return { transport, ws, frames, owned }
}

test('a RECEIPT the server sends in pieces confirms what the page sent, frees room once and hands every row once', () => {
  const { transport, ws, frames, owned } = openWire()
  const { path } = transport.link
  const data = encode.text(0, '"x"', 1)
  transport.sendFrame({ kind: 'data', frame: data })

  // The server's own sender, at the shortest ping interval, sends a receipt that large in two pieces.
  const messages: Uint8Array<ArrayBuffer>[] = []
  const server = new SocketSender({
    socket: { send: (message) => messages.push(message) },
    owner: { onRoom: () => {} },
    pingInterval: 1_000,
    gathersData: true,
  })
  const rows = Array.from({ length: 4_000 }, (_, ix) => ({ ix, lastSeq: ix, byteLimit: 1_000, msgLimit: 10 }))
  server.send(encode.receipt({ frontier: data.byteLength, timing: null, rows }))
  expect(messages.map((message) => decode(message).tag)).toEqual([TAG.PIECE, TAG.PIECE])

  expect(path.took).toBe(0)
  for (const message of messages) ws.deliver(message)
  expect(path.took).toBe(data.byteLength)
  expect(owned.headroom).toBe(1)
  const receipts = frames.filter((frame) => frame.tag === TAG.RECEIPT)
  expect(receipts).toHaveLength(1)
  expect(receipts[0]).toMatchObject({ rows })
})
