// The SSE→WS switch: at the probe's READY the page seals its SSE wire's uplink with the BARRIER and sends on the
// WebSocket from then on, as far as READY's early bytes go till the server's COMMITTED. The old wire's frames were all
// written before the new wire's, so they reach their channels as they arrive, and the new wire's wait for its FIN.
//
// The browser e2e proves an upgrade happens and delivers exactly-once; it cannot pin these
// orderings. This spec drives the REAL ClientConnection against a scripted SSE server and a fake
// WebSocket, so each interleaving is chosen rather than raced.

import { afterEach, beforeEach, describe, expect, test, vi } from 'vitest'
import type { Message, Peer } from 'crossws'
import { defined } from '../../defined.fixture.js'

import { ClientConnection, type MuxChannel } from './ClientConnection.js'
import { ClientChannel } from './ClientChannel.js'
// Loaded ahead: the steps below don't wait for an import.
import './WireLifecycle.js'
import type { ReceivedFrame } from './pairPublishes.js'
import { Upgrade, type ProbeOwner, type UpgradeSource, type UpgradeTarget } from './Upgrade.js'
import { Session } from './Session.js'
import { decode, encode, isOneFrame, messageFrames } from '../../wire/frame.js'
import { TAG } from '../../wire/tags.js'
import type { DecodedFrame } from '../../wire/frame.js'
import { decodeU32 } from '../../wire/envelope.js'
import { uint8ArrayToBase64url } from '../../wire/base64url.js'
import {
  CREDIT_MSG_WINDOW_INITIAL,
  CREDIT_WINDOW_INITIAL_BYTES,
  CREDIT_WINDOW_MAX_BYTES,
  UPGRADE_EARLY_BYTES,
  WIRE_MAX_RAW_FRAME_BYTES,
} from '../../constants.js'
import { BYTES_AXIS, MESSAGES_AXIS } from '../../flowControl/credit.js'
import { fakeMuxChannel } from './fakeMuxChannel.fixture.js'
import { createDeferred } from '../../../utils/createDeferred.js'
import { handleSseChannelRequest } from '../server/sse.js'
import { getTelefuncChannelOptions } from '../server/ws.js'
import { ServerChannel } from '../server/ServerChannel.js'
import { WireSender } from '../server/WireSender.js'
import { getChannelMux } from '../server/ChannelMux.js'

// The orderings below are pinned apart from the deadlines: a loaded runner must not reach one between steps. The
// deadlines have their own tests, on the real bounds.
const patienceBounds = vi.hoisted(() => ({ min: 60_000, max: 60_000 }))
vi.mock('../../constants.js', async (importOriginal) => ({
  ...(await importOriginal<typeof import('../../constants.js')>()),
  get UPGRADE_PATIENCE_MIN_MS() {
    return patienceBounds.min
  },
  get UPGRADE_PATIENCE_MAX_MS() {
    return patienceBounds.max
  },
  RECONCILE_TIMEOUT_MS: 60_000,
}))
const pingDeadlines = vi.hoisted(() => ({ real: false }))
vi.mock('../../wire/pingDeadline.js', async (importOriginal) => {
  const actual = await importOriginal<typeof import('../../wire/pingDeadline.js')>()
  return {
    ...actual,
    pingDeadline: (...args: Parameters<typeof actual.pingDeadline>) =>
      pingDeadlines.real ? actual.pingDeadline(...args) : 60_000,
  }
})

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
  onclose: ((ev: { code: number; reason: string }) => void) | null = null
  onerror: (() => void) | null = null
  onmessage: ((ev: { data: ArrayBuffer }) => void) | null = null
  binaryType = 'blob'
  readyState = 1
  /** Frames the client sent on this socket, decoded. */
  readonly sent: DecodedFrame[] = []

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
  close(): void {
    if (this.readyState === 3) return
    this.readyState = 3
    this.onclose?.({ code: 1006, reason: '' })
  }
  /** Server→client on this socket. */
  deliver(frame: Uint8Array): void {
    this.onmessage?.({ data: bytes(frame).buffer })
  }
}

function reconciled(extra: { ix: number; sessionId: string; pingInterval?: number; creditWindow?: number }) {
  return encode.reconciled({
    sessionId: extra.sessionId,
    open: [{ ix: extra.ix, lastSeq: 0 }],
    reconnectTimeout: 60_000,
    idleTimeout: 60_000,
    pingInterval: extra.pingInterval ?? 100_000,
    maxFrameBytes: WIRE_MAX_RAW_FRAME_BYTES,
    creditWindow: extra.creditWindow ?? 1_000_000,
    sseFlushThrottle: 300,
    ssePostIdleFlushDelay: 50,
    transports: ['sse', 'ws'],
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
    end: () => controller.close(),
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

/** A batch POST the scripted server read: its frames, and what it answered, `lost` where the page got no answer. */
type Post = { frames: DecodedFrame[]; status: number | 'lost' }

type Harness = {
  ix: number
  sessionId: string
  probe: FakeWebSocket
  /** Resolves with the attempt of the BARRIER the page sealed its old wire with. */
  barrierSent: Promise<{ attempt: number }>
  /** Resolves with the frames the server read from the streaming upload once it read its end. */
  uploadEnded: Promise<DecodedFrame[]>
  pushOld: (frame: Uint8Array) => void
  /** The old wire's stream ends. */
  endOld: () => void
  /** How many event streams the page opened. */
  opens: () => number
  dispatched: DecodedFrame[]
  connection: ClientConnection
  channel: MuxChannel
  /** Registers `channel` on the connection. */
  register: (channel: MuxChannel) => void
  /** The batch POSTs after the open, in order. */
  posts: Post[]
  /** What the server read of the old wire's uplink, in batch POSTs or on the streaming upload, in order. */
  upstream: DecodedFrame[]
}

type UpgradeOptions = {
  holdUpload?: boolean
  /** The server refuses the streaming upload: the page sends in batch POSTs, which a proxy refuses past `limit` bytes.
   *  `loseBarrierAnswer`: the POST that carries the barrier reaches the server, and its answer never reaches the page.
   *  `loseBarrier`: that POST never reaches the server. `answerDataAfterMs`: a POST of data with no barrier reaches the
   *  server that long after it went. */
  batch?: {
    limit?: number
    retryAfterS?: number
    loseBarrierAnswer?: boolean
    loseBarrier?: boolean
    answerDataAfterMs?: number
  }
  /** Runs once the wire is open, before the probe's READY. */
  beforeReady?: (connection: ClientConnection, channel: MuxChannel) => void
  /** What the probe's READY lets the page send on it before the commit. */
  earlyBytes?: number
  /** The ping interval the server's RECONCILED sets. */
  pingInterval?: number
  /** The credit window the server's RECONCILED sets. */
  creditWindow?: number
  /** The page's channel is a `ClientChannel`, not a fake. */
  clientChannel?: boolean
}

/** Connect over SSE, reconcile, and let the client probe WS: stops once the probe sent its PREPARE. */
async function connectAndProbe({
  holdUpload = false,
  batch,
  pingInterval,
  creditWindow,
  clientChannel = false,
}: UpgradeOptions = {}) {
  const dispatched: DecodedFrame[] = []
  const sessionId = crypto.randomUUID()
  let ix = 0
  // The first event stream's, which its upload's ack may reach before its open is answered; each reopen gets its own.
  const downstreams = [makeDownstream()]
  let opened = 0

  let resolveBarrier!: (value: { attempt: number }) => void
  const barrierSent = new Promise<{ attempt: number }>((resolve) => {
    resolveBarrier = resolve
  })

  let releaseUpload = () => {}
  const uploadRead = holdUpload ? new Promise<void>((resolve) => (releaseUpload = resolve)) : Promise.resolve()
  const { promise: uploadEnded, resolve: uploadEnd } = createDeferred<DecodedFrame[]>()
  const uploaded: DecodedFrame[] = []
  const posts: Post[] = []
  const upstream: DecodedFrame[] = []

  const onUpstreamFrame = (frame: DecodedFrame) => {
    upstream.push(frame)
    if (frame.tag === TAG.BARRIER) resolveBarrier({ attempt: frame.attempt })
  }

  const fetchImpl = (async (_url: string, init: RequestInit) => {
    const body = init.body as unknown
    if (body instanceof Blob) {
      const raw = new Uint8Array(await body.arrayBuffer())
      const frames = parseLengthPrefixed(raw)
      const metadata = JSON.parse(new TextDecoder().decode(frames[0]!))
      const decoded = frames.slice(1).map((frame) => decode(bytes(frame)))
      if (!metadata.streamResponse && raw.byteLength > (batch?.limit ?? Infinity)) {
        posts.push({ frames: decoded, status: 413 })
        const retryAfter = batch?.retryAfterS === undefined ? undefined : { 'Retry-After': String(batch.retryAfterS) }
        return new Response('', { status: 413, headers: retryAfter })
      }
      if (batch?.loseBarrier === true && decoded.some((frame) => frame.tag === TAG.BARRIER)) {
        throw new TypeError('Failed to fetch')
      }
      const data =
        decoded.some((frame) => frame.tag === TAG.TEXT) && !decoded.some((frame) => frame.tag === TAG.BARRIER)
      if (!metadata.streamResponse && data && batch?.answerDataAfterMs) await delay(batch.answerDataAfterMs)
      for (const frame of decoded) {
        if (frame.tag === TAG.RECONCILE) ix = frame.payload.open[0]?.ix ?? 0
        onUpstreamFrame(frame)
      }
      if (!metadata.streamResponse) {
        const lost = batch?.loseBarrierAnswer === true && decoded.some((frame) => frame.tag === TAG.BARRIER)
        posts.push({ frames: decoded, status: lost ? 'lost' : 200 })
        if (lost) throw new TypeError('Failed to fetch')
        return new Response('', { status: 200 })
      }
      if (opened++ > 0) downstreams.push(makeDownstream())
      const downstream = defined(downstreams.at(-1))
      downstream.open()
      downstream.push(reconciled({ ix, sessionId, pingInterval, creditWindow }))
      return new Response(downstream.stream as BodyInit, {
        status: 200,
        headers: { 'Content-Type': 'text/event-stream' },
      })
    }
    // A server that refuses the streaming upload leaves the page in batch POSTs.
    if (batch) return new Response('', { status: 400 })
    // Long-lived upstream POST: ack it (that is what keeps the client in duplex mode), then hold
    // the response open and read frames as the client pushes them, as the real server does.
    defined(downstreams.at(-1)).push(encode.streamRequestOpenAck())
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

  const options = {
    transports: ['sse', 'ws'] as const,
    fetchImpl,
    session: new Session({ url: 'http://test.local/_telefunc', perCall: false }),
    connectionKey: crypto.randomUUID(),
  }
  const channel = clientChannel
    ? new ClientChannel({
        channelId: crypto.randomUUID(),
        connection: { ...options, transports: [...options.transports] },
      })
    : fakeMuxChannel({ _dispatchFrame: (frame) => dispatched.push(frame) })
  // A `ClientChannel` registers itself on the session's connection.
  const connection = clientChannel
    ? defined(options.session.connections.values().next().value)
    : ClientConnection.getOrCreate(channel, { ...options, transports: [...options.transports] })

  await settle()
  const old = defined(downstreams[0])
  if (holdUpload) {
    // The page owes the server a RECEIPT for this mark, which waits behind the record the server stopped reading.
    old.push(encode.receiptReq(1))
    await settle()
  }
  const probe = defined(FakeWebSocket.last)
  expect(probe.sent.find((frame) => frame.tag === TAG.PREPARE)).toBeDefined()
  const harness: Harness = {
    ix,
    sessionId,
    probe,
    barrierSent,
    uploadEnded,
    pushOld: old.push,
    endOld: old.end,
    opens: () => opened,
    dispatched,
    connection,
    channel,
    register: (other) => void ClientConnection.getOrCreate(other, { ...options, transports: [...options.transports] }),
    posts,
    upstream,
  }
  return { harness, releaseUpload }
}

/** As `connectAndProbe`, then answer PREPARE with READY, and stop at the moment the barrier sealed the old wire: the
 *  switch, before the old wire's FIN or the new wire's COMMITTED. */
async function upgradeToBarrier(options: UpgradeOptions = {}): Promise<Harness> {
  const { harness: h, releaseUpload } = await connectAndProbe(options)
  options.beforeReady?.(h.connection, h.channel)
  h.probe.deliver(encode.ready({ earlyBytes: options.earlyBytes ?? UPGRADE_EARLY_BYTES }))
  if (options.holdUpload) {
    await settle()
    releaseUpload()
  }

  // A refusal's wait holds the barrier back as long.
  const waited = settle().then(() => delay(1_000 * (options.batch?.retryAfterS ?? 0)))
  const barrier = await Promise.race([h.barrierSent, waited.then(() => null)])
  expect(barrier, 'the client should have emitted its barrier').not.toBeNull()
  return h
}

const texts = (frames: DecodedFrame[]) => frames.map((frame) => (frame as { text: string }).text)

const realWebSocket = globalThis.WebSocket

beforeEach(() => {
  FakeWebSocket.last = null
  ;(globalThis as unknown as { WebSocket: unknown }).WebSocket = FakeWebSocket
})
afterEach(() => {
  ;(globalThis as unknown as { WebSocket: unknown }).WebSocket = realWebSocket
  vi.restoreAllMocks()
})

const tagsOf = (frames: DecodedFrame[]) => frames.map((frame) => frame.tag)

describe('SSE→WS switch', () => {
  test("the old wire's frames go as they come, the new wire's once the old wire's FIN came", async () => {
    const h = await upgradeToBarrier()

    // The new wire's frame comes first: it waits, while the old wire's goes at once.
    h.probe.deliver(encode.text(h.ix, '"new-1"', 2))
    h.pushOld(encode.text(h.ix, '"old-1"', 1))
    await settle()
    expect(texts(h.dispatched)).toEqual(['"old-1"'])

    h.probe.deliver(encode.committed())
    await settle()
    expect(texts(h.dispatched), 'COMMITTED is no FIN: the old wire may still deliver').toEqual(['"old-1"'])

    h.pushOld(encode.fin())
    await settle()
    expect(texts(h.dispatched)).toEqual(['"old-1"', '"new-1"'])
    h.probe.deliver(encode.text(h.ix, '"new-2"', 3))
    await settle()
    expect(texts(h.dispatched)).toEqual(['"old-1"', '"new-1"', '"new-2"'])
  })

  test("the page's sends go on the WebSocket from the seal, as far as READY's early bytes go, the rest once COMMITTED came", async () => {
    const h = await upgradeToBarrier({ earlyBytes: 0 })
    h.connection.sendSequenced(h.channel, 'data', encode.text, '"up-1"')
    await settle()
    expect(tagsOf(h.probe.sent)).not.toContain(TAG.TEXT)
    h.probe.deliver(encode.committed())
    await settle()
    expect(texts(h.probe.sent.filter((frame) => frame.tag === TAG.TEXT))).toEqual(['"up-1"'])

    const granted = await upgradeToBarrier()
    granted.connection.sendSequenced(granted.channel, 'data', encode.text, '"up-1"')
    await settle()
    expect(texts(granted.probe.sent.filter((frame) => frame.tag === TAG.TEXT))).toEqual(['"up-1"'])
  })

  test('a RECEIPT letting a channel go waits behind the data held for the COMMITTED, and a PING goes ahead of it', async () => {
    const { harness: h } = await connectAndProbe({ pingInterval: 20_000 })
    const closing = fakeMuxChannel()
    h.register(closing)
    await settle()
    const open = defined(defined(h.upstream.findLast((frame) => frame.tag === TAG.RECONCILE)).payload.open[0])
    h.pushOld(reconciled({ ix: open.ix, sessionId: h.sessionId, pingInterval: 20_000 }))
    await settle()
    vi.useFakeTimers()
    try {
      h.probe.deliver(encode.ready({ earlyBytes: 0 }))
      await vi.advanceTimersByTimeAsync(0)
      h.connection.sendSequenced(h.channel, 'data', encode.text, '"up-1"')
      await vi.advanceTimersByTimeAsync(0)
      h.connection.serverEnded(closing)
      const before = h.probe.sent.length
      await vi.advanceTimersByTimeAsync(20_000)
      expect(tagsOf(h.probe.sent.slice(before))).toEqual([TAG.PING])
      expect(tagsOf(h.probe.sent)).not.toContain(TAG.TEXT)
      h.probe.deliver(encode.committed())
      await vi.advanceTimersByTimeAsync(20_000)
      const order = h.probe.sent.flatMap((frame) => {
        if (frame.tag === TAG.TEXT) return [frame.text]
        if (frame.tag === TAG.RECEIPT && frame.released.length > 0) return [`release ${frame.released.join()}`]
        return []
      })
      expect(order).toEqual(['"up-1"', `release ${open.ix}`])
    } finally {
      vi.useRealTimers()
    }
  })

  test("the WebSocket cuts the page's sends by the ping interval the old wire's RECONCILED set", async () => {
    const h = await upgradeToBarrier()
    h.probe.deliver(encode.committed())
    h.pushOld(encode.fin())
    await settle()
    // Past a piece at the least ping interval, 1 s, within one at the 5 s or more the RECONCILED set.
    h.connection.sendSequenced(h.channel, 'data', encode.text, `"${'x'.repeat(60 * 1024)}"`)
    await settle()
    expect(tagsOf(h.probe.sent)).toContain(TAG.TEXT)
    expect(tagsOf(h.probe.sent)).not.toContain(TAG.PIECE)
  })

  test("a channel registered while the page switches sends its RECONCILE once the old wire's FIN came", async () => {
    const h = await upgradeToBarrier()
    h.register(fakeMuxChannel())
    await settle()
    expect(tagsOf(h.probe.sent)).not.toContain(TAG.RECONCILE)
    h.pushOld(encode.fin())
    await settle()
    expect(tagsOf(h.probe.sent)).toContain(TAG.RECONCILE)
  })

  test("a RECONCILED that came on the old wire while the page switches leaves its follow-up till the old wire's FIN", async () => {
    const { harness: h } = await connectAndProbe()
    h.register(fakeMuxChannel())
    await settle()
    const inFlight = defined(h.upstream.findLast((frame) => frame.tag === TAG.RECONCILE))
    h.probe.deliver(encode.ready({ earlyBytes: UPGRADE_EARLY_BYTES }))
    await h.barrierSent
    h.register(fakeMuxChannel())
    await settle()
    h.pushOld(reconciled({ ix: defined(inFlight.payload.open[0]).ix, sessionId: h.sessionId }))
    await settle()
    expect(tagsOf(h.probe.sent)).not.toContain(TAG.RECONCILE)
    h.pushOld(encode.fin())
    await settle()
    expect(tagsOf(h.probe.sent).filter((tag) => tag === TAG.RECONCILE)).toHaveLength(1)
  })

  test("the new wire's frames held till the old wire's FIN take credit, but the windows don't grow on them", async () => {
    const h = await upgradeToBarrier()
    const credit = h.channel._attach.receiveCredit
    h.channel._dispatchFrame = (frame) => {
      if (frame.tag !== TAG.TEXT) return
      credit.onConsumed(frame.bytes, credit.onReceived(frame.bytes))
    }
    h.channel._onDemand = (axes, round) => credit.onDemand(axes, round)
    let seq = 0
    // Ten messages, then the server's word that it ran out of message credit, in rounds of 50 ms.
    const deliverAndDemand = (mark: number) => {
      for (let i = 0; i < 10; i++) h.probe.deliver(encode.text(h.ix, '"new"', ++seq))
      h.probe.deliver(encode.receiptReq(mark, { roundUs: 50_000, rows: [{ ix: h.ix, axes: MESSAGES_AXIS }] }))
    }

    deliverAndDemand(1)
    h.probe.deliver(encode.committed())
    h.pushOld(encode.fin())
    await settle()
    expect(credit.msgWindow).toBe(CREDIT_MSG_WINDOW_INITIAL)
    expect(credit.limits().msgLimit, 'the held messages were consumed').toBe(10 + CREDIT_MSG_WINDOW_INITIAL)

    // The clock stands still: a slow machine would make these messages look slow.
    const now = performance.now()
    vi.spyOn(performance, 'now').mockReturnValue(now)
    deliverAndDemand(2)
    await settle()
    expect(credit.msgWindow, 'the frames that come as they arrive grow it').toBeGreaterThan(CREDIT_MSG_WINDOW_INITIAL)
  })

  test("held frames whose listeners finish after the old wire's FIN don't grow the windows, the frames after them do", async () => {
    const h = await upgradeToBarrier()
    const credit = h.channel._attach.receiveCredit
    // The channel's listener returns a promise: each frame is consumed once it settles.
    const listening: (() => void)[] = []
    h.channel._dispatchFrame = (frame) => {
      if (frame.tag !== TAG.TEXT) return
      const sampled = credit.onReceived(frame.bytes)
      listening.push(() => credit.onConsumed(frame.bytes, sampled))
    }
    h.channel._onDemand = (axes, round) => credit.onDemand(axes, round)
    let seq = 0
    const deliver = (n: number) => {
      for (let i = 0; i < n; i++) h.probe.deliver(encode.text(h.ix, '"new"', ++seq))
    }
    const demand = (mark: number) =>
      h.probe.deliver(encode.receiptReq(mark, { roundUs: 50_000, rows: [{ ix: h.ix, axes: MESSAGES_AXIS }] }))
    const settleListeners = (n: number) => {
      for (const done of listening.splice(0, n)) done()
    }

    deliver(10)
    h.probe.deliver(encode.committed())
    h.pushOld(encode.fin())
    await settle()
    // The clock stands still: a slow machine would make these messages look slow.
    const now = performance.now()
    vi.spyOn(performance, 'now').mockReturnValue(now)
    // A frame comes as it arrives, then the held frames' listeners settle, within the sender's round.
    deliver(1)
    settleListeners(10)
    demand(1)
    expect(credit.msgWindow).toBe(CREDIT_MSG_WINDOW_INITIAL)

    settleListeners(1)
    deliver(10)
    settleListeners(10)
    demand(2)
    expect(credit.msgWindow, 'the frames that come as they arrive grow it').toBeGreaterThan(CREDIT_MSG_WINDOW_INITIAL)
  })

  test("a held frame whose listener finishes after newer frames' doesn't grow the byte window, though it takes credit", async () => {
    const h = await upgradeToBarrier({ clientChannel: true, creditWindow: CREDIT_WINDOW_MAX_BYTES })
    const credit = h.channel._attach.receiveCredit
    // Each frame is consumed once its listener's promise settles, `settles[i]` that of the i-th to arrive.
    const settles: (() => void)[] = []
    ;(h.channel as ClientChannel).listen(() => new Promise<void>((resolve) => settles.push(resolve)))
    let seq = 0
    const deliver = (text: string) => h.probe.deliver(encode.text(h.ix, text, ++seq))
    const demand = (mark: number, axes: number) =>
      h.probe.deliver(encode.receiptReq(mark, { roundUs: 50_000, rows: [{ ix: h.ix, axes }] }))

    deliver(`"${'x'.repeat(1024 * 1024)}"`)
    h.probe.deliver(encode.committed())
    h.pushOld(encode.fin())
    await settle()
    // The sample's clock moves only as the test says, from the first frame that comes as it arrives.
    let now = performance.now()
    vi.spyOn(performance, 'now').mockImplementation(() => now)
    deliver('"new-1"')
    deliver('"new-2"')
    demand(1, BYTES_AXIS)
    // Their consumption, a fifth of the sender's round in: the frames that came as they arrived are done first, the held
    // one after them.
    now += 10
    for (const i of [1, 2, 0]) defined(settles[i])()
    await delay(0)
    expect(credit.byteWindow).toBe(CREDIT_WINDOW_INITIAL_BYTES)
    expect(credit.limits().msgLimit - credit.msgWindow, 'the held message was consumed').toBe(3)

    for (let i = 0; i < 10; i++) deliver('"new"')
    for (const done of settles.slice(3)) done()
    await delay(0)
    demand(2, MESSAGES_AXIS)
    expect(credit.msgWindow, 'the frames that come as they arrive grow it').toBeGreaterThan(CREDIT_MSG_WINDOW_INITIAL)
  })

  test('a streaming upload the server stopped reading still carries its RECEIPT, then the barrier, before its end', async () => {
    const h = await upgradeToBarrier({ holdUpload: true })
    const uploaded = await h.uploadEnded
    expect(uploaded.slice(-2).map((frame) => frame.tag)).toEqual([TAG.RECEIPT, TAG.BARRIER])
  })
})

describe('SSE→WS switch failures', () => {
  test('a probe that closes before its READY leaves the SSE wire as it was, its uplink unsealed', async () => {
    const { harness: h } = await connectAndProbe()
    h.probe.close()
    await settle()
    h.connection.sendSequenced(h.channel, 'data', encode.text, '"up-1"')
    await delay(500)
    expect(texts(h.upstream.filter((frame) => frame.tag === TAG.TEXT))).toEqual(['"up-1"'])
    expect(tagsOf(h.upstream)).not.toContain(TAG.BARRIER)
    expect(h.opens()).toBe(1)
    h.pushOld(encode.text(h.ix, '"old-1"', 1))
    await settle()
    expect(texts(h.dispatched)).toEqual(['"old-1"'])
  })

  test("the WebSocket closing before the old wire's FIN loses both wires: what it delivered goes unread, and the page reconnects over SSE", async () => {
    const h = await upgradeToBarrier()
    h.probe.deliver(encode.text(h.ix, '"new-1"', 2))
    h.pushOld(encode.text(h.ix, '"old-1"', 1))
    h.probe.close()
    await vi.waitFor(() => expect(h.opens()).toBe(2), { timeout: 5_000 })
    expect(texts(h.dispatched)).toEqual(['"old-1"'])
  })

  test('the old wire ending without its FIN loses both wires, and the page reconnects over SSE', async () => {
    const h = await upgradeToBarrier()
    h.probe.deliver(encode.committed())
    h.probe.deliver(encode.text(h.ix, '"new-1"', 2))
    h.endOld()
    await vi.waitFor(() => expect(h.opens()).toBe(2), { timeout: 5_000 })
    expect(h.probe.readyState).toBe(3)
    expect(texts(h.dispatched)).toEqual([])
  })
})

describe('SSE→WS handoff over batch POSTs', () => {
  /** What the POSTs the server took carried, by tag and seq, in order. */
  const taken = (posts: Post[]) =>
    posts
      .filter(({ status }) => status !== 413)
      .flatMap(({ frames }) => frames)
      .filter((frame) => frame.tag === TAG.TEXT || frame.tag === TAG.BARRIER)
      .map((frame) => (frame.tag === TAG.TEXT ? `text ${frame.seq}` : 'barrier'))
  /** Three data frames past what a POST under `limit` takes, queued as the probe's READY comes. Once a refusal halves
   *  the POSTs, each goes alone, with room for the barrier beside it. */
  const queueData = (limit: number) => (connection: ClientConnection, channel: MuxChannel) => {
    const text = `"${'x'.repeat(limit / 3)}"`
    for (let i = 0; i < 3; i++) connection.sendSequenced(channel, 'data', encode.text, text)
  }

  // Refused with a wait to keep, the data is held through it, and the barrier waits behind it.
  test.each([undefined, 1])(
    'a POST a proxy refused for its size, Retry-After %s, goes again in smaller ones, the barrier last, once',
    async (retryAfterS) => {
      const limit = 4 * 1024
      const h = await upgradeToBarrier({ batch: { limit, retryAfterS }, beforeReady: queueData(limit) })
      await settle()
      expect(h.posts.filter(({ status }) => status === 413)).not.toHaveLength(0)
      expect(taken(h.posts)).toEqual(['text 1', 'text 2', 'text 3', 'barrier'])
      expect(h.posts.at(-1)?.frames.at(-1)?.tag).toBe(TAG.BARRIER)
    },
  )

  test('a mark the old wire asks of the page while its barrier waits is answered ahead of the barrier', async () => {
    const limit = 4 * 1024
    const { harness: h } = await connectAndProbe({ batch: { limit, retryAfterS: 1 } })
    queueData(limit)(h.connection, h.channel)
    h.probe.deliver(encode.ready({ earlyBytes: UPGRADE_EARLY_BYTES }))
    await settle()
    // The refusal's wait holds the barrier back: the server's room for the old wire frees only by the page's receipts.
    const asked = h.upstream.length
    h.pushOld(encode.receiptReq(2, { roundUs: 0, rows: [] }))
    await h.barrierSent
    const after = tagsOf(h.upstream.slice(asked))
    expect(after).toContain(TAG.RECEIPT)
    expect(after.indexOf(TAG.RECEIPT)).toBeLessThan(after.indexOf(TAG.BARRIER))
  })

  test('a barrier whose POST got no answer goes no more, and the switch completes', async () => {
    const h = await upgradeToBarrier({ batch: { loseBarrierAnswer: true } })
    await settle()
    expect(h.posts.filter(({ frames }) => frames.some((frame) => frame.tag === TAG.BARRIER))).toHaveLength(1)

    h.probe.deliver(encode.text(h.ix, '"new-1"', 2))
    h.pushOld(encode.text(h.ix, '"old-1"', 1))
    // A mark the server waits on, on the old wire after its barrier: the page answers it on no wire, as the old one
    // sends nothing more, through a wait past the POST throttle, which a receipt would wait out.
    h.pushOld(encode.receiptReq(2, { roundUs: 0, rows: [] }))
    await delay(500)
    h.probe.deliver(encode.committed())
    h.pushOld(encode.fin())
    await settle()
    expect(texts(h.dispatched)).toEqual(['"old-1"', '"new-1"'])
    expect(h.probe.readyState, 'the page stays on the WebSocket').toBe(FakeWebSocket.OPEN)
    expect(h.posts.filter(({ frames }) => frames.some((frame) => frame.tag === TAG.BARRIER))).toHaveLength(1)
    expect(h.posts.at(-1)?.frames.at(-1)?.tag).toBe(TAG.BARRIER)
  })

  test('a barrier whose POST never reached the server gives the switch up after its patience, though the old wire delivers', async () => {
    const { harness: h } = await connectAndProbe({ batch: { loseBarrier: true } })
    const actual = await vi.importActual<typeof import('../../constants.js')>('../../constants.js')
    patienceBounds.min = actual.UPGRADE_PATIENCE_MIN_MS
    patienceBounds.max = actual.UPGRADE_PATIENCE_MAX_MS
    vi.useFakeTimers()
    try {
      h.probe.deliver(encode.ready({ earlyBytes: 0 }))
      // The server, which never saw the barrier, keeps the page's session on the old wire and sends on it.
      let seq = 0
      const oldWireDelivers = async (ms: number) => {
        h.pushOld(encode.text(h.ix, `"old-${++seq}"`, seq))
        await vi.advanceTimersByTimeAsync(ms)
      }
      for (let at = 0; at < 2_500; at += 500) await oldWireDelivers(500)
      await oldWireDelivers(400)
      expect(h.probe.readyState, 'the page still waits for the COMMITTED').toBe(FakeWebSocket.OPEN)
      await oldWireDelivers(200)
      expect(h.probe.readyState, 'the page gave the switch up').toBe(3)
      for (let at = 0; at < 10_000 && h.opens() === 1; at += 500) await vi.advanceTimersByTimeAsync(500)
      expect(h.opens(), 'the page reconnected over SSE').toBe(2)
    } finally {
      vi.useRealTimers()
      patienceBounds.min = patienceBounds.max = 60_000
    }
  })

  test('a probe whose early bytes ran out keeps its heartbeat while a data POST holds the barrier back', async () => {
    const { harness: h } = await connectAndProbe({ batch: { answerDataAfterMs: 100_000 }, pingInterval: 20_000 })
    vi.useFakeTimers()
    try {
      h.connection.sendSequenced(h.channel, 'data', encode.text, '"up-1"')
      await vi.advanceTimersByTimeAsync(500)
      h.probe.deliver(encode.ready({ earlyBytes: 0 }))
      await vi.advanceTimersByTimeAsync(0)
      h.connection.sendSequenced(h.channel, 'data', encode.text, '"up-2"')
      // The server answers at once each PING that reaches it, for past the ping deadline.
      let answered = 0
      for (let at = 0; at < 90_000; at += 500) {
        await vi.advanceTimersByTimeAsync(500)
        for (; answered < tagsOf(h.probe.sent).filter((tag) => tag === TAG.PING).length; answered++)
          h.probe.deliver(encode.pong())
      }
      expect(tagsOf(h.upstream)).not.toContain(TAG.BARRIER)
      expect(tagsOf(h.probe.sent)).not.toContain(TAG.TEXT)
      expect(h.probe.readyState, 'the page still waits for the barrier to go').toBe(FakeWebSocket.OPEN)
      await vi.advanceTimersByTimeAsync(20_000)
      expect(taken(h.posts)).toEqual(['text 1', 'barrier'])
      h.probe.deliver(encode.committed())
      h.pushOld(encode.fin())
      await vi.advanceTimersByTimeAsync(100)
      expect(texts(h.probe.sent.filter((frame) => frame.tag === TAG.TEXT))).toEqual(['"up-2"'])
      expect(h.probe.readyState, 'the page stays on the WebSocket').toBe(FakeWebSocket.OPEN)
      expect(h.opens()).toBe(1)
    } finally {
      vi.useRealTimers()
    }
  })

  test('a data POST still out at the seal keeps the switch alive past its patience, and the barrier goes behind it', async () => {
    const { harness: h } = await connectAndProbe({ batch: { answerDataAfterMs: 5_000 } })
    const actual = await vi.importActual<typeof import('../../constants.js')>('../../constants.js')
    patienceBounds.min = actual.UPGRADE_PATIENCE_MIN_MS
    patienceBounds.max = actual.UPGRADE_PATIENCE_MAX_MS
    vi.useFakeTimers()
    try {
      h.connection.sendSequenced(h.channel, 'data', encode.text, '"up-1"')
      await vi.advanceTimersByTimeAsync(500)
      h.probe.deliver(encode.ready({ earlyBytes: 0 }))
      // The data POST is answered some 4.5 s after the seal, past the patience of 3 s.
      await vi.advanceTimersByTimeAsync(4_400)
      expect(tagsOf(h.upstream)).not.toContain(TAG.BARRIER)
      expect(h.probe.readyState, 'the page still waits for the barrier to go').toBe(FakeWebSocket.OPEN)
      await vi.advanceTimersByTimeAsync(1_000)
      expect(taken(h.posts)).toEqual(['text 1', 'barrier'])
      h.probe.deliver(encode.committed())
      h.pushOld(encode.fin())
      await vi.advanceTimersByTimeAsync(100)
      expect(h.probe.readyState, 'the page stays on the WebSocket').toBe(FakeWebSocket.OPEN)
      expect(h.opens()).toBe(1)
    } finally {
      vi.useRealTimers()
      patienceBounds.min = patienceBounds.max = 60_000
    }
  })

  /** The page on the real server, in batch POSTs, as its streaming upload is refused. Its WebSocket reaches the server's
   *  hooks, whose frames reach the page once `probeAnswers` resolves; each POST goes through `post`, which hands it to
   *  the server with `toServer`. */
  function connectToServer(post: (tags: number[], toServer: () => Promise<Response>) => Promise<Response>) {
    const { hooks } = getTelefuncChannelOptions()
    const probeAnswers = createDeferred<void>()
    class ServerWebSocket extends FakeWebSocket {
      private readonly peer: Peer
      constructor(url: string) {
        super(url)
        this.peer = {
          request: new Request(url.replace(/^ws/, 'http')),
          send: (frame: Uint8Array) => void probeAnswers.promise.then(() => this.deliver(frame.slice())),
          terminate: () => this.close(),
          close: () => this.close(),
          bufferedAmount: 0,
        } as unknown as Peer
        void hooks.open?.(this.peer)
      }
      override send(data: ArrayBuffer | Uint8Array): void {
        super.send(data)
        const message = new Uint8Array(data).slice()
        void hooks.message?.(this.peer, { uint8Array: () => message } as unknown as Message)
      }
      override close(): void {
        if (this.readyState === 3) return
        super.close()
        void hooks.close?.(this.peer, { code: 1006, reason: '' })
      }
    }
    ;(globalThis as unknown as { WebSocket: unknown }).WebSocket = ServerWebSocket

    let opens = 0
    const fetchImpl = (async (url: string, init: RequestInit) => {
      const body = init.body
      if (!(body instanceof Blob)) return new Response('', { status: 400 })
      const raw = new Uint8Array(await body.arrayBuffer())
      const [metadata, ...frames] = parseLengthPrefixed(raw)
      if (JSON.parse(new TextDecoder().decode(metadata)).streamResponse) opens++
      const toServer = async () => {
        const answer = await handleSseChannelRequest(new Request(url, { ...init, body: raw }), undefined)
        return new Response(answer.body as BodyInit, {
          status: answer.statusCode,
          headers: [['Content-Type', answer.contentType], ...answer.headers],
        })
      }
      return post(
        frames.map((frame) => defined(frame[0])),
        toServer,
      )
    }) as unknown as typeof fetch

    const id = crypto.randomUUID()
    const received: string[] = []
    const server = new ServerChannel<string, never>({ id })
    server.listen((value) => void received.push(value))
    getChannelMux().registerChannel(server)
    const channel = fakeMuxChannel({ id })
    const connection = ClientConnection.getOrCreate(channel, {
      transports: ['sse', 'ws'],
      fetchImpl,
      session: new Session({ url: 'http://test.local/_telefunc', perCall: false }),
      connectionKey: crypto.randomUUID(),
    })
    return { connection, channel, received, probeAnswers, opens: () => opens }
  }

  test("the old wire's PINGs keep the server's ping deadline off it while a data POST holds the barrier back", async () => {
    pingDeadlines.real = true
    vi.useFakeTimers()
    try {
      let holdPings = false
      const { promise: barrierGoes, resolve: barrierGo } = createDeferred<void>()
      const { connection, channel, received, probeAnswers, opens } = connectToServer(async (tags, toServer) => {
        // A proxy answers the PINGs held from here 404 as the barrier goes, ahead of its answer.
        if (holdPings && tags.every((tag) => tag === TAG.PING)) {
          await barrierGoes
          return new Response('', { status: 404 })
        }
        if (tags.includes(TAG.BARRIER)) {
          barrierGo()
          await delay(1)
        }
        const answer = await toServer()
        // The server reads a POST of data at once; its answer reaches the page 14 s later.
        if (tags.includes(TAG.TEXT)) await delay(14_000)
        return answer
      })
      await vi.advanceTimersByTimeAsync(100)
      connection.sendSequenced(channel, 'data', encode.text, '"up-1"')
      await vi.advanceTimersByTimeAsync(500)
      expect(received).toEqual(['up-1'])
      // The probe's READY comes while the data POST is out: the barrier waits behind it, past the server's ping
      // deadline of 12.5 s.
      probeAnswers.resolve()
      await vi.advanceTimersByTimeAsync(7_000)
      // The next PING is answered once the barrier went.
      holdPings = true
      await vi.advanceTimersByTimeAsync(10_000)
      const probe = defined(FakeWebSocket.last)
      expect(probe.readyState, 'the page switched to the WebSocket').toBe(FakeWebSocket.OPEN)
      expect(opens()).toBe(1)
      connection.sendSequenced(channel, 'data', encode.text, '"up-2"')
      await vi.advanceTimersByTimeAsync(100)
      expect(texts(probe.sent.filter((frame) => frame.tag === TAG.TEXT))).toEqual(['"up-2"'])
      expect(received).toEqual(['up-1', 'up-2'])
    } finally {
      vi.useRealTimers()
      pingDeadlines.real = false
    }
  })

  test.each([
    ['forwards it', (toServer: () => Promise<Response>) => toServer()],
    ['refuses it for its size', async () => new Response('', { status: 413, headers: { 'Retry-After': '10' } })],
  ] as const)(
    "the old wire's PINGs keep the server's ping deadline off it while a proxy holds the barrier's POST and %s late",
    async (_, answer) => {
      pingDeadlines.real = true
      vi.useFakeTimers()
      try {
        const held: number[][] = []
        const { connection, channel, received, probeAnswers, opens } = connectToServer(async (tags, toServer) => {
          // A proxy holds the first POST with the barrier 9 s, past the server's ping deadline of 12.5 s from the PING
          // the server last read before the barrier left.
          if (tags.includes(TAG.BARRIER) && held.length === 0) {
            held.push(tags)
            await delay(9_000)
            return answer(toServer)
          }
          const response = await toServer()
          // The server reads the first POST of data at once; its answer reaches the page 14 s later.
          if (tags.includes(TAG.TEXT) && held.length === 0) await delay(14_000)
          return response
        })
        await vi.advanceTimersByTimeAsync(100)
        connection.sendSequenced(channel, 'data', encode.text, '"up-1"')
        await vi.advanceTimersByTimeAsync(500)
        expect(received).toEqual(['up-1'])
        // The probe's READY comes while the data POST is out: the barrier waits behind the second text, and goes with it.
        connection.sendSequenced(channel, 'data', encode.text, '"up-2"')
        probeAnswers.resolve()
        await vi.advanceTimersByTimeAsync(40_000)
        expect(held).toEqual([[TAG.TEXT, TAG.BARRIER]])
        const probe = defined(FakeWebSocket.last)
        expect(probe.readyState, 'the page switched to the WebSocket').toBe(FakeWebSocket.OPEN)
        expect(opens()).toBe(1)
        connection.sendSequenced(channel, 'data', encode.text, '"up-3"')
        await vi.advanceTimersByTimeAsync(100)
        expect(texts(probe.sent.filter((frame) => frame.tag === TAG.TEXT))).toEqual(['"up-3"'])
        expect(received).toEqual(['up-1', 'up-2', 'up-3'])
      } finally {
        vi.useRealTimers()
        pingDeadlines.real = false
      }
    },
  )

  test("the old wire's PINGs keep the server's ping deadline off it while a proxy holds the barrier's POST that went at the seal, and stop once it is answered", async () => {
    pingDeadlines.real = true
    vi.useFakeTimers()
    try {
      const pingsAt: number[] = []
      let barrierAnsweredAt = Number.POSITIVE_INFINITY
      const { connection, channel, received, probeAnswers, opens } = connectToServer(async (tags, toServer) => {
        if (tags.every((tag) => tag === TAG.PING)) pingsAt.push(performance.now())
        // A proxy holds the barrier's POST 14 s, past the server's ping deadline of 12.5 s.
        if (tags.includes(TAG.BARRIER)) {
          await delay(14_000)
          const response = await toServer()
          barrierAnsweredAt = performance.now()
          return response
        }
        return toServer()
      })
      // The server holds the old wire's FIN, so that its PINGs stop on the answer alone, the wire still up.
      const fin = createDeferred<void>()
      const seal = WireSender.prototype.seal
      const sealing = vi.spyOn(WireSender.prototype, 'seal').mockImplementation(function (this: WireSender, last) {
        void fin.promise.then(() => seal.call(this, last))
      })
      await vi.advanceTimersByTimeAsync(100)
      connection.sendSequenced(channel, 'data', encode.text, '"up-1"')
      await vi.advanceTimersByTimeAsync(500)
      expect(received).toEqual(['up-1'])
      const sealedAt = performance.now()
      probeAnswers.resolve()
      await vi.advanceTimersByTimeAsync(15_000)
      expect(barrierAnsweredAt).toBeLessThan(performance.now())
      // Two of the old wire's ping intervals past the answer.
      await vi.advanceTimersByTimeAsync(barrierAnsweredAt + 10_000 - performance.now())
      expect(pingsAt.filter((at) => at > sealedAt && at < barrierAnsweredAt)).not.toHaveLength(0)
      expect(pingsAt.filter((at) => at >= barrierAnsweredAt)).toEqual([])
      expect(sealing, 'the server committed the switch, its FIN held').toHaveBeenCalledOnce()
      fin.resolve()
      await vi.advanceTimersByTimeAsync(5_000)
      const probe = defined(FakeWebSocket.last)
      expect(probe.readyState, 'the page switched to the WebSocket').toBe(FakeWebSocket.OPEN)
      expect(opens()).toBe(1)
      connection.sendSequenced(channel, 'data', encode.text, '"up-2"')
      await vi.advanceTimersByTimeAsync(100)
      expect(texts(probe.sent.filter((frame) => frame.tag === TAG.TEXT))).toEqual(['"up-2"'])
      expect(received).toEqual(['up-1', 'up-2'])
    } finally {
      vi.useRealTimers()
      pingDeadlines.real = false
    }
  })

  test("the old wire sends no more PINGs once its barrier's POST failed on the way", async () => {
    pingDeadlines.real = true
    vi.useFakeTimers()
    try {
      const pingsAt: number[] = []
      let failedAt = Number.POSITIVE_INFINITY
      const { connection, channel, probeAnswers } = connectToServer(async (tags, toServer) => {
        if (tags.every((tag) => tag === TAG.PING)) pingsAt.push(performance.now())
        if (tags.includes(TAG.BARRIER)) {
          await delay(1_000)
          failedAt = performance.now()
          throw new TypeError('Failed to fetch')
        }
        return toServer()
      })
      await vi.advanceTimersByTimeAsync(100)
      connection.sendSequenced(channel, 'data', encode.text, '"up-1"')
      await vi.advanceTimersByTimeAsync(500)
      probeAnswers.resolve()
      // Short of the server's ping deadline, which ends the old wire.
      await vi.advanceTimersByTimeAsync(10_000)
      expect(failedAt).toBeLessThan(performance.now())
      expect(pingsAt.filter((at) => at > failedAt)).toEqual([])
    } finally {
      vi.useRealTimers()
      pingDeadlines.real = false
    }
  })

  test("the old wire's first PING at the seal goes an interval after the server last answered it, though a POST that left since is out", async () => {
    pingDeadlines.real = true
    vi.useFakeTimers()
    try {
      let dataPosts = 0
      let pingLost = false
      const { connection, channel, received, probeAnswers, opens } = connectToServer(async (tags, toServer) => {
        if (tags.includes(TAG.TEXT)) {
          // The server reads the first POST of data at once; its answer reaches the page 8.25 s later.
          if (++dataPosts === 1) {
            const response = await toServer()
            await delay(8_250)
            return response
          }
          // A proxy holds the second 9 s.
          if (dataPosts === 2) await delay(9_000)
          return toServer()
        }
        // The heartbeat's PING that goes alone meanwhile is lost on the way.
        if (dataPosts === 1 && !pingLost && tags.every((tag) => tag === TAG.PING)) {
          pingLost = true
          throw new TypeError('Failed to fetch')
        }
        return toServer()
      })
      await vi.advanceTimersByTimeAsync(100)
      connection.sendSequenced(channel, 'data', encode.text, '"up-1"')
      await vi.advanceTimersByTimeAsync(8_500)
      expect(received).toEqual(['up-1'])
      expect(pingLost).toBe(true)
      connection.sendSequenced(channel, 'data', encode.text, '"up-2"')
      await vi.advanceTimersByTimeAsync(100)
      // The probe's READY comes while the second data POST is out, past an interval since the server last read the
      // old wire: the barrier waits behind the POST, which the server would read only past its ping deadline.
      probeAnswers.resolve()
      await vi.advanceTimersByTimeAsync(20_000)
      const probe = defined(FakeWebSocket.last)
      expect(probe.readyState, 'the page switched to the WebSocket').toBe(FakeWebSocket.OPEN)
      expect(opens()).toBe(1)
      expect(dataPosts).toBe(2)
      connection.sendSequenced(channel, 'data', encode.text, '"up-3"')
      await vi.advanceTimersByTimeAsync(100)
      expect(texts(probe.sent.filter((frame) => frame.tag === TAG.TEXT))).toEqual(['"up-3"'])
      expect(received).toEqual(['up-1', 'up-2', 'up-3'])
    } finally {
      vi.useRealTimers()
      pingDeadlines.real = false
    }
  })
})

describe('SSE→WS deadlines at a 2000 ms round trip', () => {
  const ROUND = 2_000

  beforeEach(async () => {
    const actual = await vi.importActual<typeof import('../../constants.js')>('../../constants.js')
    patienceBounds.min = actual.UPGRADE_PATIENCE_MIN_MS
    patienceBounds.max = actual.UPGRADE_PATIENCE_MAX_MS
    vi.useFakeTimers()
  })
  afterEach(() => {
    vi.useRealTimers()
    patienceBounds.min = patienceBounds.max = 60_000
  })

  /** An upgrade between fakes, the old wire's round trip `ROUND`: the probe opens on `open()`, READY comes on `ready()`. */
  function fakeUpgrade() {
    const events: string[] = []
    let downlinkActiveAt = Number.NEGATIVE_INFINITY
    let probeOwner: ProbeOwner | null = null
    let opening: { resolve: () => void; signal: AbortSignal } | null = null
    const from = {
      seal: () => void events.push('seal'),
      link: { demands: { handOver() {} } },
      uplinkActiveAt: Number.NEGATIVE_INFINITY,
      get downlinkActiveAt() {
        return downlinkActiveAt
      },
      detachHeartbeat() {},
      abandonActiveTransport() {},
      dispose() {},
    } as unknown as UpgradeSource
    const to = {
      probe: (owner: ProbeOwner, signal: AbortSignal) =>
        new Promise((resolve) => {
          probeOwner = owner
          const probe = { ping() {}, send() {} }
          opening = { resolve: () => resolve(signal.aborted ? null : probe), signal }
          signal.addEventListener('abort', () => resolve(null), { once: true })
        }),
      adoptProbe() {},
      link: { demands: {} },
      dispose() {},
    } as unknown as UpgradeTarget
    const upgrade = new Upgrade({
      owner: {
        swap: () => void events.push('swap'),
        switched: () => void events.push('switched'),
        lost: () => {
          events.push('lost')
          upgrade.stop()
        },
        maybeUpgrade() {},
      },
    })
    const start = () =>
      void upgrade.start(from, to, { sessionId: 'session', attempt: 2, pingInterval: 1_000, oldRound: ROUND })
    return {
      events,
      upgrade,
      start,
      to,
      open: () => defined(opening).resolve(),
      ready: () => defined(probeOwner).onProbeFrame(decode(encode.ready({ earlyBytes: 0 })) as ReceivedFrame),
      committed: () => upgrade.takes(decode(encode.committed()) as ReceivedFrame, to),
      oldWireDelivers: () => (downlinkActiveAt = performance.now()),
    }
  }

  test('the switch gives up once the old wire delivered nothing for its patience after the COMMITTED, whatever the new wire delivers', async () => {
    const u = fakeUpgrade()
    u.start()
    await vi.advanceTimersByTimeAsync(0)
    u.open()
    await vi.advanceTimersByTimeAsync(1_000)
    u.ready()
    await vi.advanceTimersByTimeAsync(0)
    u.committed()
    expect(u.events).toEqual(['seal', 'swap'])
    const patience = 3 * ROUND
    // The new wire delivers all along: its frames wait for the FIN, and say nothing of the old wire.
    const newWireDelivers = async (ms: number) => {
      for (let at = 0; at < ms; at += 500) {
        u.upgrade.takes(decode(encode.text(0, '"new"', 1)) as ReceivedFrame, u.to)
        await vi.advanceTimersByTimeAsync(500)
      }
    }
    await newWireDelivers(3_000)
    // The old wire delivered: the quiet runs from then.
    u.oldWireDelivers()
    await newWireDelivers(patience - 500)
    expect(u.events).toEqual(['seal', 'swap'])
    await newWireDelivers(1_000)
    expect(u.events).toEqual(['seal', 'swap', 'lost'])
  })
})
