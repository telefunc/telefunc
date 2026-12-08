// The SSE→WS handoff's join: the client flips to the new wire, then waits for BOTH completion frames — FIN on
// the old wire, RECONCILED on the new one — before it resumes dispatching. They cross two
// sockets, so they can arrive in either order, and anything that lands mid-join must be held and
// replayed in the right order afterwards.
//
// The browser e2e proves an upgrade happens and delivers exactly-once; it cannot pin these
// orderings. This spec drives the REAL ClientConnection against a scripted SSE server and a fake
// WebSocket, so each interleaving is chosen rather than raced.

import { afterEach, beforeEach, describe, expect, test, vi } from 'vitest'
import { defined } from '../../defined.fixture.js'

import { ClientConnection, type MuxChannel } from './ClientConnection.js'
import { decode, encode, isOneFrame, messageFrames } from '../../wire/frame.js'
import { TAG } from '../../wire/tags.js'
import type { DecodedFrame } from '../../wire/frame.js'
import { decodeU32 } from '../../wire/envelope.js'
import { uint8ArrayToBase64url } from '../../wire/base64url.js'
import { WIRE_MAX_RAW_FRAME_BYTES, WS_CLOSE_PAGE_LEFT } from '../../constants.js'
import { fakeMuxChannel } from './fakeMuxChannel.fixture.js'
import { createDeferred } from '../../../utils/createDeferred.js'
import { ProtocolViolationError } from '../../wire/protocolViolation.js'

// This spec pins the upgrade's order, not its deadlines: a loaded runner must not reach one between steps.
vi.mock('../../constants.js', async (importOriginal) => ({
  ...(await importOriginal<typeof import('../../constants.js')>()),
  WS_PROBE_TIMEOUT_MS: 60_000,
  UPGRADE_ATTEMPT_TIMEOUT_MS: 60_000,
  UPGRADE_HANDOFF_JOIN_TIMEOUT_MS: 60_000,
  RECONCILE_TIMEOUT_MS: 60_000,
}))
vi.mock('../../wire/pingDeadline.js', async (importOriginal) => ({
  ...(await importOriginal<typeof import('../../wire/pingDeadline.js')>()),
  pingDeadline: () => 60_000,
}))

const delay = (ms: number) => new Promise((r) => setTimeout(r, ms))
/** Long enough for the connect POST, the probe handshake and any chained microtasks to drain. */
const settle = async () => {
  for (let i = 0; i < 20; i++) await delay(5)
}

const bytes = (frame: Uint8Array) => frame as Uint8Array<ArrayBuffer>

class FakeWebSocket {
  static OPEN = 1
  static last: FakeWebSocket | null = null
  onopen: (() => void) | null = null
  onclose: (() => void) | null = null
  onerror: (() => void) | null = null
  onmessage: ((ev: { data: ArrayBuffer }) => void) | null = null
  binaryType = 'blob'
  readyState = 1
  /** Frames the client sent on this socket, decoded. */
  readonly sent: DecodedFrame[] = []
  closeCode: number | undefined

  constructor(_url: string) {
    FakeWebSocket.last = this
    queueMicrotask(() => this.onopen?.())
  }
  send(data: ArrayBuffer | Uint8Array): void {
    const message = bytes(data instanceof Uint8Array ? data : new Uint8Array(data))
    for (const raw of isOneFrame(message) ? [message] : messageFrames(message)) {
      const frame = decode(raw)
      this.sent.push(frame)
    }
  }
  close(code?: number): void {
    if (this.readyState === 3) return
    this.readyState = 3
    this.closeCode = code
    this.onclose?.()
  }
  /** Server→client on this socket. */
  deliver(frame: Uint8Array): void {
    this.onmessage?.({ data: bytes(frame).buffer })
  }
}

function reconciled(extra: { ix: number; sessionId: string; upgradeId?: string }) {
  return encode.reconciled({
    sessionId: extra.sessionId,
    open: [{ ix: extra.ix, lastSeq: 0 }],
    reconnectTimeout: 60_000,
    idleTimeout: 60_000,
    pingInterval: 100_000,
    maxFrameBytes: WIRE_MAX_RAW_FRAME_BYTES,
    creditWindow: 1_000_000,
    sseFlushThrottle: 300,
    ssePostIdleFlushDelay: 50,
    transports: ['sse', 'ws'],
    ...(extra.upgradeId === undefined ? {} : { upgradeId: extra.upgradeId }),
  })
}

/** SSE downstream the client reads (server→client on the old wire). */
function makeDownstream() {
  let controller!: ReadableStreamDefaultController<Uint8Array>
  const enc = new TextEncoder()
  const stream = new ReadableStream<Uint8Array>({ start: (c) => (controller = c) })
  return {
    stream,
    open: () => controller.enqueue(enc.encode(': open\n\n')),
    push: (frame: Uint8Array) => controller.enqueue(enc.encode(`data: ${uint8ArrayToBase64url(bytes(frame))}\n\n`)),
  }
}

function parseLengthPrefixed(buf: Uint8Array): Uint8Array[] {
  const out: Uint8Array[] = []
  let off = 0
  while (off + 4 <= buf.length) {
    const len = decodeU32(bytes(buf.subarray(off, off + 4)))
    off += 4
    out.push(buf.subarray(off, off + len))
    off += len
  }
  return out
}

type Harness = {
  ix: number
  probe: FakeWebSocket
  /** Resolves once the client has emitted its barrier RECONCILE on the old wire. */
  barrierSent: Promise<{ upgradeId: string }>
  /** Resolves with the frames the server read from the streaming upload once it read its end. */
  uploadEnded: Promise<DecodedFrame[]>
  pushOld: (frame: Uint8Array) => void
  /** The session the page named in its RECONCILE, and the leaves it posted. */
  pageSessionId: string
  leaves: unknown[]
  dispatched: DecodedFrame[]
  connection: ClientConnection
  channel: MuxChannel
}

/** Connect over SSE, reconcile, let the client probe WS, answer PREPARE with READY, and stop at
 *  the moment the barrier has been emitted — the start of the join, before either completion frame lands.
 *  `holdUpload`: the server stops reading the streaming upload partway into the record after its metadata, and sends a
 *  RECEIPT_REQ, until the barrier was emitted. `stopAtPrepare`: stop once the probe sent its PREPARE, unanswered. */
async function upgradeToBarrier({ holdUpload = false, stopAtPrepare = false } = {}): Promise<Harness> {
  const dispatched: DecodedFrame[] = []
  const channel = fakeMuxChannel({ _dispatchFrame: (frame) => dispatched.push(frame) })
  const sessionId = crypto.randomUUID()
  let ix = 0
  const downstream = makeDownstream()

  let resolveBarrier!: (value: { upgradeId: string }) => void
  const barrierSent = new Promise<{ upgradeId: string }>((resolve) => {
    resolveBarrier = resolve
  })

  let releaseUpload = () => {}
  const uploadRead = holdUpload ? new Promise<void>((resolve) => (releaseUpload = resolve)) : Promise.resolve()
  const { promise: uploadEnded, resolve: uploadEnd } = createDeferred<DecodedFrame[]>()
  const uploaded: DecodedFrame[] = []
  const leaves: unknown[] = []
  let pageSessionId = ''

  const onUpstreamFrame = (frame: DecodedFrame) => {
    if (frame.tag === TAG.BARRIER) resolveBarrier({ upgradeId: frame.payload.upgradeId })
  }

  const fetchImpl = (async (_url: string, init: RequestInit) => {
    const body = init.body as unknown
    if (body instanceof Blob) {
      const frames = parseLengthPrefixed(new Uint8Array(await body.arrayBuffer()))
      const metadata = JSON.parse(new TextDecoder().decode(frames[0]!))
      if (metadata.leave) leaves.push(metadata.leave)
      for (const raw of frames.slice(1)) {
        const frame = decode(bytes(raw))
        if (frame.tag === TAG.RECONCILE) {
          ix = frame.payload.open[0]?.ix ?? 0
          pageSessionId = frame.payload.sessionId
        }
        onUpstreamFrame(frame)
      }
      if (!metadata.streamResponse) return new Response('', { status: 200 })
      downstream.open()
      downstream.push(reconciled({ ix, sessionId }))
      return new Response(downstream.stream as BodyInit, {
        status: 200,
        headers: { 'Content-Type': 'text/event-stream' },
      })
    }
    // Long-lived upstream POST: ack it (that is what keeps the client in duplex mode), then hold
    // the response open and read frames as the client pushes them, as the real server does.
    downstream.push(encode.streamRequestOpenAck())
    const stream = body as ReadableStream<Uint8Array>
    return await new Promise<Response>((resolve, reject) => {
      init.signal?.addEventListener('abort', () => reject(new DOMException('aborted', 'AbortError')), { once: true })
      void (async () => {
        const reader = stream.getReader()
        let buf = new Uint8Array(0)
        let sawMetadata = false
        while (true) {
          const { value, done } = await reader.read()
          if (done) break
          const next = new Uint8Array(buf.length + value.length)
          next.set(buf)
          next.set(value, buf.length)
          buf = next
          if (sawMetadata) await uploadRead
          while (buf.length >= 4) {
            const len = decodeU32(bytes(buf.subarray(0, 4)))
            if (buf.length < 4 + len) break
            const raw = buf.subarray(4, 4 + len)
            buf = buf.subarray(4 + len)
            if (!sawMetadata) {
              sawMetadata = true
              continue
            }
            const frame = decode(bytes(raw))
            uploaded.push(frame)
            onUpstreamFrame(frame)
          }
        }
        uploadEnd(uploaded)
        resolve(new Response('', { status: 200 }))
      })().catch(reject)
    })
  }) as unknown as typeof fetch

  const connection = ClientConnection.getOrCreate('http://test.local/_telefunc', channel, {
    transports: ['sse', 'ws'],
    fetchImpl,
    connectionKey: crypto.randomUUID(),
  })

  await settle()
  if (holdUpload) {
    // The page owes the server a RECEIPT for this mark, which waits behind the record the server stopped reading.
    downstream.push(encode.receiptReq(1))
    await settle()
  }
  const probe = defined(FakeWebSocket.last)
  const prepared = defined(probe.sent.find((frame) => frame.tag === TAG.PREPARE))
  if (!stopAtPrepare) {
    probe.deliver(encode.ready({ upgradeId: prepared.payload.upgradeId }))
    if (holdUpload) {
      await settle()
      releaseUpload()
    }

    const barrier = await Promise.race([barrierSent, settle().then(() => null)])
    expect(barrier, 'the client should have emitted its barrier').not.toBeNull()
  }

  return {
    ix,
    probe,
    barrierSent,
    uploadEnded,
    pushOld: downstream.push,
    pageSessionId,
    leaves,
    dispatched,
    connection,
    channel,
  }
}

/** What the page reports as uncaught from here on: what a frame's handling throws, rethrown in a microtask. */
function captureReported(): unknown[] {
  const reported: unknown[] = []
  const queue = globalThis.queueMicrotask
  vi.spyOn(globalThis, 'queueMicrotask').mockImplementation((callback) =>
    queue(() => {
      try {
        callback()
      } catch (err) {
        reported.push(err)
      }
    }),
  )
  return reported
}

const realWebSocket = globalThis.WebSocket

let page: EventTarget
const pagehide = () => page.dispatchEvent(Object.assign(new Event('pagehide'), { persisted: false }))

beforeEach(() => {
  FakeWebSocket.last = null
  ;(globalThis as unknown as { WebSocket: unknown }).WebSocket = FakeWebSocket
  page = new EventTarget()
  vi.stubGlobal('addEventListener', page.addEventListener.bind(page))
  vi.stubGlobal('removeEventListener', page.removeEventListener.bind(page))
})
afterEach(() => {
  ;(globalThis as unknown as { WebSocket: unknown }).WebSocket = realWebSocket
  vi.restoreAllMocks()
  vi.unstubAllGlobals()
})

describe('SSE→WS handoff join', () => {
  test('RECONCILED then FIN: held frames replay old wire first, in order', async () => {
    const h = await upgradeToBarrier()
    const { upgradeId } = await h.barrierSent

    // Both wires keep talking across the join; nothing may reach the channel yet.
    h.pushOld(encode.text(h.ix, '"old-1"', 1))
    h.probe.deliver(encode.text(h.ix, '"new-1"', 2))
    await settle()
    expect(h.dispatched).toEqual([])

    h.probe.deliver(reconciled({ ix: h.ix, sessionId: crypto.randomUUID(), upgradeId }))
    await settle()
    expect(h.dispatched, 'RECONCILED alone must not end the join — FIN is still outstanding').toEqual([])

    h.pushOld(encode.fin())
    await settle()
    expect(h.dispatched.map((f) => (f as { text: string }).text)).toEqual(['"old-1"', '"new-1"'])
  })

  test('FIN then RECONCILED: the reordered completion frames still complete the join', async () => {
    const h = await upgradeToBarrier()
    const { upgradeId } = await h.barrierSent

    h.pushOld(encode.text(h.ix, '"old-1"', 1))
    h.pushOld(encode.fin())
    await settle()
    expect(h.dispatched, 'FIN alone must not end the join — RECONCILED is still outstanding').toEqual([])

    h.probe.deliver(encode.text(h.ix, '"new-1"', 2))
    h.probe.deliver(reconciled({ ix: h.ix, sessionId: crypto.randomUUID(), upgradeId }))
    await settle()
    expect(h.dispatched.map((f) => (f as { text: string }).text)).toEqual(['"old-1"', '"new-1"'])
  })

  test('a streaming upload the server stopped reading still carries its RECEIPT, then the barrier, before its end', async () => {
    const h = await upgradeToBarrier({ holdUpload: true })
    const uploaded = await h.uploadEnded
    expect(uploaded.slice(-2).map((frame) => frame.tag)).toEqual([TAG.RECEIPT, TAG.BARRIER])
  })

  test("a RECONCILED for another upgrade's id is reported as the server's protocol violation, and settles nothing", async () => {
    const h = await upgradeToBarrier()
    await h.barrierSent
    const reported = captureReported()

    h.probe.deliver(reconciled({ ix: h.ix, sessionId: crypto.randomUUID(), upgradeId: 'someone-elses' }))
    h.pushOld(encode.fin())
    h.probe.deliver(encode.text(h.ix, '"new-1"', 1))
    await settle()
    expect(reported).toEqual([new ProtocolViolationError('RECONCILED of another upgrade')])
    expect(h.dispatched, 'the join must still be waiting for its own RECONCILED').toEqual([])
  })
})

describe("a page's leave", () => {
  test("goes once in the middle of its upgrade, naming its probe's attempt, whose WebSocket closes saying so", async () => {
    const h = await upgradeToBarrier({ stopAtPrepare: true })
    pagehide()
    pagehide()
    await settle()
    expect(h.leaves).toEqual([{ sessionId: h.pageSessionId, attempt: 2 }])
    expect(h.probe.closeCode).toBe(WS_CLOSE_PAGE_LEFT)
  })

  test('goes once from the WebSocket its upgrade joined, which closes saying so', async () => {
    const h = await upgradeToBarrier()
    const { upgradeId } = await h.barrierSent
    h.probe.deliver(reconciled({ ix: h.ix, sessionId: crypto.randomUUID(), upgradeId }))
    h.pushOld(encode.fin())
    await settle()
    pagehide()
    await settle()
    expect(h.leaves).toEqual([{ sessionId: h.pageSessionId, attempt: 2 }])
    expect(h.probe.closeCode).toBe(WS_CLOSE_PAGE_LEFT)
  })
})
