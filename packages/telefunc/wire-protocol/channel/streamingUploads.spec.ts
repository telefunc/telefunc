// A Cloudflare page's uplink rides streaming uploads beside its WebSocket. Each case drives the real client and server
// modules through fake sockets and requests, so the order of its steps is chosen rather than raced.

import { afterEach, expect, test, vi } from 'vitest'
import { config as serverConfig } from '../../node/server/serverConfig.js'
import { assert } from '../../utils/assert.js'
import { ChannelMux, type ServerTransport } from './server/ChannelMux.js'
import { ServerChannel } from './server/ServerChannel.js'
import * as server from './server/UploadChain.js'
import * as client from './client/UploadChain.js'
import { WsTransport } from './client/WsTransport.js'
import { Session } from './client/Session.js'
import type { TransportOwner } from './client/WireLifecycle.js'
import { ChannelPageLeftError } from './channelErrors.js'
import { FrameReader } from '../wire/FrameReader.js'
import { decode, encode, isOneFrame, messageFrames } from '../wire/frame.js'
import { encodeSseRequestMetadata, encodeU32, parseSseRequestMetadata, textDecoder } from '../wire/envelope.js'
import { TAG } from '../wire/tags.js'
import type { ReconciledPayload } from '../wire/payloads.js'
import { CHANNEL_TRANSPORT, WS_CLOSE_PAGE_LEFT } from '../constants.js'

vi.mock('../constants.js', async (importOriginal) => ({
  ...(await importOriginal<typeof import('../constants.js')>()),
  UPLOAD_ROTATE_MESSAGES: 2,
  UPLOAD_MAX_MESSAGES: 2,
}))

afterEach(() => {
  vi.unstubAllGlobals()
  vi.restoreAllMocks()
})

serverConfig.channel = { transports: ['sse', 'ws'] }

const settle = async () => {
  for (let i = 0; i < 20; i++) await new Promise((resolve) => setTimeout(resolve, 1))
}
const textEncoder = new TextEncoder()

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

function transportWithUploadProbe(fetchImpl: typeof fetch, onTransportFrame = vi.fn()) {
  vi.stubGlobal('WebSocket', FakeWebSocket)
  FakeWebSocket.made = []
  const owner = new Proxy<Partial<TransportOwner>>(
    { onTransportFrame },
    { get: (target, key) => Reflect.get(target, key) ?? (() => {}) },
  ) as TransportOwner
  const transport = new WsTransport({
    session: new Session({ url: 'http://localhost/_telefunc', perCall: false }),
    uploadRequests: { fetchImpl, userHeaders: undefined },
    owner,
  })
  transport.start()
  const carrying = FakeWebSocket.made[0]
  assert(carrying)
  carrying.open()
  transport.applyReconciledSettings({ pingInterval: 60_000, uploadChain: { id: 'chain' } } as ReconciledPayload)
  return { transport, carrying }
}

/** A transport whose WebSocket carried its uplink on an upload, then was lost. */
function transportAfterLostUploads() {
  const { transport, carrying } = transportWithUploadProbe(() => new Promise<Response>(() => {}))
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
  const next = FakeWebSocket.made[1]
  assert(next)
  next.open()
  transport.dispose()
  expect(carrying.closes).toEqual([WS_CLOSE_PAGE_LEFT])
  expect(next.closes).toEqual([WS_CLOSE_PAGE_LEFT])
})

test('a late upload-open ACK after the probe is declined stays inside the WebSocket transport', async () => {
  const fetchImpl = vi.fn<typeof fetch>(async () => new Response(null, { status: 400 }))
  const onTransportFrame = vi.fn()
  const { transport, carrying } = transportWithUploadProbe(fetchImpl, onTransportFrame)
  try {
    await vi.waitFor(() => expect(fetchImpl.mock.calls[0]?.[1]?.signal?.aborted).toBe(true))
    carrying.deliver(encode.streamRequestOpenAck(0))
    expect(onTransportFrame).not.toHaveBeenCalled()
    carrying.deliver(encode.text(0, 'null', 1))
    expect(onTransportFrame).toHaveBeenCalledOnce()
  } finally {
    transport.dispose()
  }
})

test('a failed ACK for the next active upload releases its reader and ends the upload chain', async () => {
  const error = new Error('socket closed while acknowledging')
  const endFault = vi.fn(() => chain.close(0))
  const chain: server.UploadChain = new server.UploadChain({
    preFinTimeoutMs: 60_000,
    owner: {
      onUploadMessage: () => null,
      captureRecvTail: () => null,
      canReply: () => true,
      onWireBytes() {},
      endFault,
      acknowledgeUpload: (index) => {
        if (index === 1) throw error
      },
      onPreFinRetired() {},
    },
  })
  const readFirst = chain.read(0, new FrameReader(uploadBody()))
  chain.onSocketMessage(encode.fin())
  expect(await readFirst).toBe('ok')

  const discard = vi.spyOn(FrameReader.prototype, 'discardRest')
  const body = uploadBody()
  await expect(chain.read(1, new FrameReader(body))).rejects.toBe(error)
  expect(endFault).toHaveBeenCalledExactlyOnceWith({ scope: 'loss', fromUpload: true })
  expect(body.locked).toBe(false)
  expect(discard).not.toHaveBeenCalled()
})

test.each([
  { name: 'RECONCILED', tag: TAG.RECONCILED },
  { name: 'PONG', tag: TAG.PONG },
])('a failed $name send during an upload closes the wire as a loss and releases both uploads', async ({ tag }) => {
  const error = new Error('socket closed while sending')
  const mux = new ChannelMux()
  const endFault = vi.spyOn(ChannelMux.prototype, 'endFault')
  const report = vi.spyOn(console, 'error').mockImplementation(() => {})
  const socket = {}
  const close = vi.fn()
  let chainId: string | undefined
  let failedSends = 0
  mux.onWireOpen(
    socket,
    {
      getConnId: () => null,
      type: CHANNEL_TRANSPORT.WS,
      wholeMessages: true,
      sendNow: (_socket, message) => {
        for (const raw of isOneFrame(message) ? [message] : messageFrames(message)) {
          const frame = decode(raw)
          if (frame.tag === tag && chainId !== undefined) {
            failedSends++
            throw error
          }
          if (frame.tag === TAG.RECONCILED) chainId = frame.payload.uploadChain?.id
        }
      },
      bufferedAmount: () => 0,
      close,
    },
    {},
  )
  const sessionId = crypto.randomUUID()
  await mux.onWireMessage(socket, encode.reconcile({ sessionId, attempt: 1, open: [] }))
  assert(chainId)
  const chain = server.getUploadChain(mux, chainId)
  assert(chain)
  const followUp = encode.reconcile({ sessionId, open: [] })
  const metadata = encodeSseRequestMetadata({ connId: chainId, uplink: 0 })
  const bytes = Uint8Array.of(...metadata, ...encodeU32(followUp.byteLength), ...followUp)
  const body = new Blob([bytes]).stream()
  const reader = new FrameReader(body)
  // The adapter can read the metadata and leave the first frame buffered before handing off the reader.
  await reader.readFrame(metadata.byteLength)
  const parkedBody = uploadBody()
  const read = chain.read(0, reader)
  if (tag === TAG.PONG) vi.spyOn(performance, 'now').mockReturnValue(performance.now() + mux.pingInterval)
  const fin = mux.onWireMessage(socket, encode.fin())
  const parked = chain.read(1, new FrameReader(parkedBody))
  try {
    await fin
    expect(parkedBody.locked).toBe(true)
    await expect(read).resolves.toBe('no-wire')
    await expect(parked).resolves.toBe('no-wire')
    expect(body.locked).toBe(false)
    expect(parkedBody.locked).toBe(false)
    expect(failedSends).toBe(1)
    expect(endFault).toHaveBeenCalledExactlyOnceWith(socket, { scope: 'loss' })
    expect(close).toHaveBeenCalledWith(socket, { how: 'transient', refusal: null }, expect.anything())
    expect(report).toHaveBeenCalled()
    expect(server.getUploadChain(mux, chainId)).toBeUndefined()
  } finally {
    chain.close(0)
  }
})

function uploadBody(): ReadableStream<Uint8Array<ArrayBuffer>> {
  return new ReadableStream({
    start(controller) {
      controller.close()
    },
  })
}

test.each(['rotate', 'finish', 'pagehide'] as const)('a full upload window delivers in order on %s', async (mode) => {
  const delivered: string[] = []
  const faults: unknown[] = []
  const ends: unknown[] = []
  const opened: number[] = []
  const firstUploadEnd = Promise.withResolvers<void>()
  const serverChain: server.UploadChain = new server.UploadChain({
    preFinTimeoutMs: 60_000,
    owner: {
      onUploadMessage: (message) => {
        delivered.push(textDecoder.decode(message))
        return null
      },
      captureRecvTail: () => null,
      canReply: () => true,
      onWireBytes() {},
      endFault: (fault) => faults.push(fault),
      acknowledgeUpload: (index) => queueMicrotask(() => clientChain.acknowledged(index)),
      onPreFinRetired() {},
    },
  })
  let requests = 0
  const statuses: number[] = []
  const fetchImpl = (async (_url: string, init: RequestInit) => {
    let body = init.body as ReadableStream<Uint8Array<ArrayBuffer>>
    // Upload 0's end is still on its way when the next uploads arrive.
    if (requests++ === 0) body = body.pipeThrough(new TransformStream({ flush: () => firstUploadEnd.promise }))
    const reader = new FrameReader(body)
    const header = await reader.readFrame(1024)
    assert(header)
    const metadata = parseSseRequestMetadata(JSON.parse(textDecoder.decode(header)))
    assert(metadata.kind === 'uplink')
    opened.push(metadata.index)
    const outcome = await serverChain.read(metadata.index, reader)
    const status = { ok: 200, 'no-wire': 400, truncated: 400 }[outcome]
    statuses.push(status)
    return new Response(null, { status })
  }) as typeof fetch
  const clientChain: client.UploadChain = new client.UploadChain({
    id: 'chain',
    requests: { url: () => 'http://localhost/_telefunc', fetchImpl, userHeaders: undefined },
    openTimeoutMs: 60_000,
    leaveSocket: () => {
      queueMicrotask(() => serverChain.onSocketMessage(encode.fin()))
      return true
    },
    onEnded: (end) => ends.push(end),
  })
  await settle()
  const messages = Array.from({ length: 11 }, (_, i) => `m${i}`)
  for (const message of messages) {
    clientChain.send(textEncoder.encode(message))
    await settle()
  }
  expect(opened).toEqual([0, 1, 2, 3, 4])
  expect(delivered).toEqual(['m0', 'm1'])

  const finishing = mode === 'finish' ? clientChain.finish(1_000) : undefined
  const finalIndex = mode === 'pagehide' ? clientChain.endForPageHide() : undefined
  const draining =
    finalIndex === undefined
      ? undefined
      : serverChain.startPageLeftDrain(client.pageLeftUploadReason(finalIndex), performance.now() + 1_000)
  await settle()
  firstUploadEnd.resolve()
  if (finishing) expect(await finishing).toEqual({ finalIndex: 5, outcome: 'verified' })
  if (mode === 'pagehide') {
    expect(finalIndex).toBe(5)
    assert(draining)
    await draining
  }
  await settle()
  if (mode === 'pagehide') expect(statuses).toEqual([200, 200, 200, 200, 200, 200])
  expect(delivered).toEqual(messages)
  expect(opened).toEqual([0, 1, 2, 3, 4, 5])
  expect(faults).toEqual([])
  expect(ends).toEqual([])
  clientChain.abort()
  serverChain.close(0)
})

test("a frame its channel refuses while the page's last upload drains ends the page's other channels at once", async () => {
  const mux = new ChannelMux()
  const socket = {}
  const sent: ReturnType<typeof decode>[] = []
  const closes: unknown[] = []
  const transport: ServerTransport<object> = {
    getConnId: () => null,
    type: CHANNEL_TRANSPORT.WS,
    wholeMessages: true,
    sendNow: (_socket, message) => {
      for (const frame of isOneFrame(message) ? [message] : messageFrames(message)) sent.push(decode(frame))
    },
    bufferedAmount: () => 0,
    close: (_socket, end) => closes.push(end),
  }
  mux.onWireOpen(socket, transport, {})
  const ends: (Error | null)[] = []
  for (const id of ['A', 'B']) {
    const channel = new ServerChannel<string, never>({ id })
    channel.onClose((err) => void ends.push(err))
    mux.registerChannel(channel)
  }
  await mux.onWireMessage(
    socket,
    encode.reconcile({
      sessionId: crypto.randomUUID(),
      attempt: 1,
      open: [
        { id: 'A', ix: 0, lastSeq: 0, initial: true },
        { id: 'B', ix: 1, lastSeq: 0, initial: true },
      ],
    }),
  )
  const reconciled = sent.find((frame) => frame.tag === TAG.RECONCILED)
  const chainId = reconciled?.payload.uploadChain?.id
  assert(chainId)
  const chain = server.getUploadChain(mux, chainId)
  assert(chain)
  const upload = new TransformStream<Uint8Array<ArrayBuffer>, Uint8Array<ArrayBuffer>>()
  const writer = upload.writable.getWriter()
  const read = chain.read(0, new FrameReader(upload.readable))
  await mux.onWireMessage(socket, encode.fin())
  mux.onWireClosed(socket, 'pageLeft', 'uplink=0')

  const refused = encode.text(0, '{bad!', 1)
  void writer.write(encodeU32(refused.byteLength))
  void writer.write(refused)
  await settle()
  expect(ends).toHaveLength(2)
  expect(ends[1]).toBeInstanceOf(ChannelPageLeftError)
  expect(closes).toEqual([])
  void writer.close()
  await read
})

test("a later upload whose page goes away while the page's uploads drain leaves the earlier upload to deliver", async () => {
  const mux = new ChannelMux()
  const socket = {}
  const sent: ReturnType<typeof decode>[] = []
  mux.onWireOpen(
    socket,
    {
      getConnId: () => null,
      type: CHANNEL_TRANSPORT.WS,
      wholeMessages: true,
      sendNow: (_socket, message) => {
        for (const frame of isOneFrame(message) ? [message] : messageFrames(message)) sent.push(decode(frame))
      },
      bufferedAmount: () => 0,
      close() {},
    },
    {},
  )
  const channel = new ServerChannel<string, never>({ id: 'A' })
  const received: string[] = []
  const ends: (Error | null)[] = []
  channel.listen((message) => void received.push(message))
  channel.onClose((err) => void ends.push(err))
  mux.registerChannel(channel)
  await mux.onWireMessage(
    socket,
    encode.reconcile({
      sessionId: crypto.randomUUID(),
      attempt: 1,
      open: [{ id: 'A', ix: 0, lastSeq: 0, initial: true }],
    }),
  )
  const chainId = sent.find((frame) => frame.tag === TAG.RECONCILED)?.payload.uploadChain?.id
  assert(chainId)
  const chain = server.getUploadChain(mux, chainId)
  assert(chain)
  const first = new TransformStream<Uint8Array<ArrayBuffer>, Uint8Array<ArrayBuffer>>()
  const writer = first.writable.getWriter()
  const readFirst = chain.read(0, new FrameReader(first.readable))
  await mux.onWireMessage(socket, encode.fin())
  const secondGone = new AbortController()
  const second = new TransformStream<Uint8Array<ArrayBuffer>, Uint8Array<ArrayBuffer>>().readable
  const third = new TransformStream<Uint8Array<ArrayBuffer>, Uint8Array<ArrayBuffer>>().readable
  const readSecond = chain.read(1, new FrameReader(second), secondGone.signal)
  const readThird = chain.read(2, new FrameReader(third))
  mux.onWireClosed(socket, 'pageLeft', 'uplink=2')

  secondGone.abort()
  await settle()
  expect(ends).toEqual([])
  const message = encode.text(0, '"m0"', 1)
  void writer.write(encodeU32(message.byteLength))
  void writer.write(message)
  void writer.close()
  expect(await readFirst).toBe('ok')
  expect(await readSecond).toBe('truncated')
  expect(await readThird).toBe('no-wire')
  expect(received).toEqual(['m0'])
  expect(second.locked).toBe(false)
  expect(third.locked).toBe(false)
  await settle()
  expect(ends).toHaveLength(1)
  expect(ends[0]).toBeInstanceOf(ChannelPageLeftError)
})

test("a RECEIPT on the page's last upload while it drains still grants its channels", async () => {
  const mux = new ChannelMux()
  const socket = {}
  const sent: ReturnType<typeof decode>[] = []
  mux.onWireOpen(
    socket,
    {
      getConnId: () => null,
      type: CHANNEL_TRANSPORT.WS,
      wholeMessages: true,
      sendNow: (_socket, message) => {
        for (const frame of isOneFrame(message) ? [message] : messageFrames(message)) sent.push(decode(frame))
      },
      bufferedAmount: () => 0,
      close() {},
    },
    {},
  )
  mux.registerChannel(new ServerChannel<string, never>({ id: 'A' }))
  await mux.onWireMessage(
    socket,
    encode.reconcile({
      sessionId: crypto.randomUUID(),
      attempt: 1,
      open: [{ id: 'A', ix: 0, lastSeq: 0, initial: true }],
    }),
  )
  const chainId = sent.find((frame) => frame.tag === TAG.RECONCILED)?.payload.uploadChain?.id
  assert(chainId)
  const chain = server.getUploadChain(mux, chainId)
  assert(chain)
  const upload = new TransformStream<Uint8Array<ArrayBuffer>, Uint8Array<ArrayBuffer>>()
  const writer = upload.writable.getWriter()
  const read = chain.read(0, new FrameReader(upload.readable))
  await mux.onWireMessage(socket, encode.fin())
  mux.onWireClosed(socket, 'pageLeft', 'uplink=0')
  const grant = vi.spyOn(ServerChannel.prototype, '_onGrant')
  const report = vi.spyOn(console, 'error').mockImplementation(() => {})

  const row = { ix: 0, lastSeq: 0, byteLimit: 1 << 20, msgLimit: 64 }
  const receipt = encode.receipt({ frontier: 0, timing: null, rows: [row] })
  void writer.write(encodeU32(receipt.byteLength))
  void writer.write(receipt)
  void writer.close()
  expect(await read).toBe('ok')
  expect(grant).toHaveBeenCalledExactlyOnceWith(row)
  expect(report).not.toHaveBeenCalled()
})
