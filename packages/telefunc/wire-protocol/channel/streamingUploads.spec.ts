// A Cloudflare page's uplink rides streaming uploads beside its WebSocket. Each case drives the real client and server
// modules through fake sockets and requests, so the order of its steps is chosen rather than raced.

import { expect, test, vi } from 'vitest'
import { WsTransport } from './client/WsTransport.js'
import type { TransportOwner } from './client/WireLifecycle.js'
import { encode } from '../wire/frame.js'
import type { ReconciledPayload } from '../wire/payloads.js'
import { WS_CLOSE_PAGE_LEFT } from '../constants.js'

class FakeWebSocket {
  static readonly OPEN = 1
  static made: FakeWebSocket[] = []
  readyState = 0
  bufferedAmount = 0
  binaryType = 'blob'
  onopen: (() => void) | null = null
  onmessage: ((event: { data: ArrayBuffer }) => void) | null = null
  onclose: (() => void) | null = null
  onerror: (() => void) | null = null
  readonly closes: (number | undefined)[] = []
  constructor() {
    FakeWebSocket.made.push(this)
  }
  send() {}
  close(code?: number) {
    this.closes.push(code)
    this.readyState = 2
  }
  open() {
    this.readyState = 1
    this.onopen?.()
  }
  deliver(frame: Uint8Array<ArrayBuffer>) {
    this.onmessage?.({ data: frame.buffer })
  }
}

/** A transport whose WebSocket carried its uplink on an upload, then was lost. */
function transportAfterLostUploads() {
  vi.stubGlobal('WebSocket', FakeWebSocket)
  FakeWebSocket.made = []
  // What the transport tells its owner plays no part here.
  const owner = new Proxy({}, { get: () => () => {} }) as TransportOwner
  const fetchImpl = (() => new Promise<Response>(() => {})) as typeof fetch
  const transport = new WsTransport({
    telefuncUrl: 'http://localhost/_telefunc',
    uploadRequests: { fetchImpl, userHeaders: undefined },
    owner,
  })
  transport.start()
  const carrying = FakeWebSocket.made[0]!
  carrying.open()
  transport.applyReconciledSettings({ pingInterval: 60_000, uploadChain: { id: 'chain' } } as ReconciledPayload)
  carrying.deliver(encode.streamRequestOpenAck(0))
  transport.abandonActiveTransport()
  return { transport, carrying }
}

test('a page that goes on over SSE closes the WebSocket that carried its uploads as lost, so its session stays', () => {
  const { transport, carrying } = transportAfterLostUploads()
  transport.dispose('switch')
  expect(carrying.closes).toEqual([undefined])
})

test('a page that leaves while its next WebSocket opens says so, once, on the one that carried its uploads', () => {
  const { transport, carrying } = transportAfterLostUploads()
  transport.start()
  const next = FakeWebSocket.made[1]!
  next.open()
  transport.dispose()
  expect(carrying.closes).toEqual([WS_CLOSE_PAGE_LEFT])
  expect(next.closes).toEqual([WS_CLOSE_PAGE_LEFT])
})
