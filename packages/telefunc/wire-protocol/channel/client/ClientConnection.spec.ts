import { afterEach, describe, expect, test, vi } from 'vitest'

import { CHANNEL_RECONNECT_INITIAL_DELAY_MS, CHANNEL_TRANSPORT, RECONCILE_TIMEOUT_MS } from '../../constants.js'
import { encodeSseRequest } from '../../wire/envelope.js'
import { decode, encode } from '../../wire/frame.js'
import { TAG } from '../../wire/tags.js'
import { uint8ArrayToBase64url } from '../../wire/base64url.js'
import { frameRefusal, wireEnd } from '../../refusal.js'
import { assert } from '../../../utils/assert.js'
import { ClientConnection } from './ClientConnection.js'
import { SseTransport } from './SseTransport.js'
import { Session } from './Session.js'
import type { SseTransportOwner } from './WireLifecycle.js'
import { fakeMuxChannel } from './fakeMuxChannel.fixture.js'
import { defined } from '../../defined.fixture.js'

/** A `fetch` whose SSE downstream never sends or closes, so RECONCILED never arrives; counts downstream opens. */
function createStalledTransport() {
  let sseDownstreamOpens = 0
  const fetchImpl: typeof fetch = async (_input, init) => {
    if (new Headers(init?.headers).get('Accept') === 'text/event-stream') sseDownstreamOpens++
    return new Response(new ReadableStream(), { status: 200, headers: { 'Content-Type': 'text/event-stream' } })
  }
  return { fetchImpl, getSseDownstreamOpens: () => sseDownstreamOpens }
}

describe('SSE reconcile watchdog', () => {
  afterEach(() => {
    vi.clearAllTimers()
    vi.useRealTimers()
  })

  test('reconnects when RECONCILED never arrives on a stalled downstream', async () => {
    vi.useFakeTimers()
    const { fetchImpl, getSseDownstreamOpens } = createStalledTransport()

    ClientConnection.getOrCreate(fakeMuxChannel(), {
      transports: [CHANNEL_TRANSPORT.SSE],
      fetch: fetchImpl,
      connectionKey: crypto.randomUUID(),
      session: new Session({ url: 'http://test.local/_telefunc' }),
    })

    // `start()` defers the first openStream by one reconcile window; let it connect.
    await vi.advanceTimersByTimeAsync(100)
    expect(getSseDownstreamOpens()).toBe(1)

    // The downstream is silent, so RECONCILED never lands. Without the watchdog the
    // connection wedges here forever: pings keep flowing but `onPongTimeout` is
    // suppressed while reconciling, so the dead wire is never noticed. The watchdog must
    // instead time out the reconcile and reconnect.
    await vi.advanceTimersByTimeAsync(RECONCILE_TIMEOUT_MS + CHANNEL_RECONNECT_INITIAL_DELAY_MS + 500)
    expect(getSseDownstreamOpens()).toBeGreaterThanOrEqual(2)
  })
})

/** A batch SSE transport behind a proxy that answers a POST body past `limit` with a 413, learned from `learned` on. */
function cappedTransport(
  limit: number,
  {
    learned = limit,
    isStalled = (_ix: number): boolean => false,
    onTransportRefused = (_transport: SseTransport): boolean => true,
  } = {},
) {
  const posts: { bytes: number; status: number; frames: Uint8Array[]; tags: number[] }[] = []
  const opened = Promise.withResolvers<void>()
  let refusal: ResponseInit | null = null
  const fetchImpl: typeof fetch = async (_input, init) => {
    if (new Headers(init?.headers).get('Accept') === 'text/event-stream')
      return new Response(new ReadableStream(), { headers: { 'Content-Type': 'text/event-stream' } })
    // The proxy refuses a streaming upload: the page sends in batch POSTs.
    if (!(init?.body instanceof Blob)) return new Response(null, { status: 400 })
    const body = new Uint8Array(await init.body.arrayBuffer())
    const view = new DataView(body.buffer)
    const frames: Uint8Array[] = []
    const tags: number[] = []
    for (let at = 4 + view.getUint32(0); at < body.length; at += 4 + view.getUint32(at)) {
      const frame = body.subarray(at + 4, at + 4 + view.getUint32(at))
      const tag = frame[0]
      assert(tag !== undefined)
      frames.push(frame)
      tags.push(tag)
    }
    const answerInit = refusal ?? { status: body.length <= limit ? 200 : 413 }
    refusal = null
    const status = answerInit.status ?? 200
    if (!init.keepalive) posts.push({ bytes: body.length, status, frames, tags })
    return new Response('ok', answerInit)
  }
  const connId = crypto.randomUUID()
  const owner: SseTransportOwner = {
    get ssePostLimit() {
      return learned
    },
    onTransportTooLarge(bytes) {
      learned = Math.min(learned, Math.floor(bytes / 2))
    },
    sessionHold: undefined,
    stageInitialReconcileBatch: () => ({
      reconcileFrame: { kind: 'reconcile', frame: encode.reconcile({ sessionId: connId, attempt: 1, open: [] }) },
      movedBufferedFrames: [],
    }),
    onTransportOpen: () => opened.resolve(),
    isStalled,
    stillOwed: () => true,
    onTransportRefused: () => onTransportRefused(transport),
    onStalledPostLost: () => 0,
    onTransportReconcileSent() {},
    onTransportAnswered() {},
    onTransportClosed() {},
    onTransportFrame() {},
    onTransportPong() {},
    onTransportReconciledPiece() {},
    onTransportHeadroom() {},
  }
  const transport = new SseTransport({
    session: new Session({ url: 'http://test.local/_telefunc' }),
    fetch: fetchImpl,
    headers: undefined,
    owner,
  })
  /** The size of a POST that carries `frames` alone. */
  const postBytes = (frames: Uint8Array<ArrayBuffer>[]) => encodeSseRequest({ connId }, frames).size
  const refuseNext = (answerInit: ResponseInit) => {
    refusal = answerInit
  }
  return { transport, opened: opened.promise, posts, postBytes, refuseNext }
}

/** What a POST's frame is, by its tag and channel, as the tests below name them. */
function nameOf(raw: Uint8Array): string {
  const frame = decode(raw)
  if (frame.tag === TAG.BINARY) return `binary ${frame.index}`
  if (frame.tag === TAG.WANT) return `want ${frame.index}`
  if (frame.tag === TAG.RECEIPT_REQ) return `demand ${frame.demand?.rows.map(({ ix }) => ix).join()}`
  if (frame.tag === TAG.RECEIPT) return 'grant'
  if (frame.tag === TAG.RECONCILE) return 'reconcile'
  return `tag ${frame.tag}`
}

describe('SSE batch POSTs behind a size cap', () => {
  const limit = 16 * 1024
  const grant = encode.receipt({
    frontier: 0,
    timing: null,
    rows: [{ ix: 1, lastSeq: 1, byteLimit: 2_500_000, msgLimit: 101 }],
  })
  /** Channel 2's data that fills a POST alone. */
  const fillingPost = (postBytes: (frames: Uint8Array<ArrayBuffer>[]) => number) =>
    encode.binary(2, new Uint8Array(limit - postBytes([encode.binary(2, new Uint8Array(0), 1)])), 1)

  test('a grant that rode a POST refused for its size rides the next one, and causes none', async () => {
    const { transport, opened, posts, postBytes } = cappedTransport(limit, { learned: Infinity })
    try {
      transport.start()
      await opened
      const data = fillingPost(postBytes)
      transport.sendFrame({ kind: 'acknowledgement', frame: grant })
      transport.sendFrame({ kind: 'data', frame: data })
      await vi.waitFor(() => expect(posts).toHaveLength(2))
      await new Promise((resolve) => setTimeout(resolve, 450))
      expect(posts.map(({ status, frames }) => [status, frames.map(nameOf)])).toEqual([
        [413, ['binary 2', 'grant']],
        [200, ['binary 2']],
      ])
      transport.sendFrame({ kind: 'data', frame: encode.binary(2, new Uint8Array(1), 2) })
      await vi.waitFor(() => expect(posts).toHaveLength(3))
      expect(posts[2]?.frames.map(nameOf)).toEqual(['binary 2', 'grant'])
    } finally {
      transport.dispose()
    }
  })

  test('a grant that rode a POST of stalled data refused for later rides its retry, and causes none', async () => {
    const { transport, opened, posts, refuseNext } = cappedTransport(Infinity, { isStalled: (ix) => ix === 2 })
    try {
      transport.start()
      await opened
      refuseNext({ status: 503, headers: { 'Retry-After': '1' } })
      transport.sendFrame({ kind: 'acknowledgement', frame: grant })
      transport.sendFrame({ kind: 'data', frame: encode.binary(2, new Uint8Array(1), 1) })
      await vi.waitFor(() => expect(posts).toHaveLength(1))
      // Past the throttle and the idle delay, within the second the answer asked to wait.
      await new Promise((resolve) => setTimeout(resolve, 450))
      expect(posts).toHaveLength(1)
      await vi.waitFor(() => expect(posts).toHaveLength(2), { timeout: 2000 })
      expect(posts.map(({ status, frames }) => [status, frames.map(nameOf)])).toEqual([
        [503, ['binary 2', 'grant']],
        [200, ['binary 2', 'grant']],
      ])
    } finally {
      transport.dispose()
    }
  })

  test('a grant that rode a POST refused for the channels it ended rides the RECONCILE after, and causes none', async () => {
    const reconcile = encode.reconcile({ sessionId: crypto.randomUUID(), attempt: 1, open: [] })
    // As the connection does when the refusal ends every channel whose data it carried: a RECONCILE a turn later.
    const endChannels = (transport: SseTransport) => {
      setTimeout(() => transport.sendFrame({ kind: 'reconcile', frame: reconcile }))
      return false
    }
    const { transport, opened, posts, refuseNext } = cappedTransport(Infinity, { onTransportRefused: endChannels })
    try {
      transport.start()
      await opened
      refuseNext({ status: 422 })
      transport.sendFrame({ kind: 'acknowledgement', frame: grant })
      transport.sendFrame({ kind: 'data', frame: encode.binary(2, new Uint8Array(1), 1) })
      await vi.waitFor(() => expect(posts).toHaveLength(2))
      // Past the throttle and the idle delay: a POST the grant caused would be out.
      await new Promise((resolve) => setTimeout(resolve, 450))
      expect(posts.map(({ status, frames }) => [status, frames.map(nameOf)])).toEqual([
        [422, ['binary 2', 'grant']],
        [200, ['reconcile', 'grant']],
      ])
    } finally {
      transport.dispose()
    }
  })

  test('an upgrade whose barrier fills a POST alone puts it through, with a grant waiting to ride', async () => {
    const { transport, opened, posts, postBytes } = cappedTransport(limit)
    const sessionId = crypto.randomUUID()
    const open: { id: string; ix: number; lastSeq: number }[] = []
    const barrierOf = () => encode.barrier({ sessionId, upgradeId: crypto.randomUUID(), open })
    while (postBytes([barrierOf()]) <= limit) open.push({ id: crypto.randomUUID(), ix: open.length, lastSeq: 0 })
    open.pop()
    const barrier = barrierOf()
    try {
      transport.start()
      await opened
      const grant = encode.receipt({
        frontier: 0,
        timing: null,
        rows: open.slice(0, 25).map(({ ix }) => ({ ix, lastSeq: 1, byteLimit: 2_500_000, msgLimit: 101 })),
      })
      expect(postBytes([grant, barrier])).toBeGreaterThan(limit)
      transport.sendFrame({ kind: 'acknowledgement', frame: grant })
      const emitted = await transport.emitBarrier(
        () => ({ kind: 'reconcile', frame: barrier }),
        new AbortController().signal,
      )
      expect(emitted).toBe('emitted')
      expect(posts.filter(({ tags }) => tags.includes(TAG.BARRIER)).map(({ status }) => status)).toEqual([200])
    } finally {
      transport.dispose()
    }
  })
})

describe('SSE close POST', () => {
  const enc = new TextEncoder()

  /** A POST's metadata, and the frames after it. */
  async function readPost(body: Blob) {
    const bytes = new Uint8Array(await body.arrayBuffer())
    const frames = 4 + new DataView(bytes.buffer).getUint32(0)
    const metadata: Record<string, unknown> = JSON.parse(new TextDecoder().decode(bytes.subarray(4, frames)))
    return { metadata, frames: bytes.subarray(frames) }
  }

  /** A page's channel on SSE alone, behind a proxy that refuses a streaming upload, whose event stream's open
   *  `answerOpen` answers. `closes` reads the close POSTs the page sent. */
  function connect(answerOpen: (open: { connId: unknown; sessionId: string; ix: number }) => Response) {
    const posts: Promise<{ keepalive: boolean; metadata: Record<string, unknown> }>[] = []
    const fetchImpl: typeof fetch = async (_input, init) => {
      // The proxy refuses a streaming upload: the page sends in batch POSTs.
      if (!(init?.body instanceof Blob)) return new Response(null, { status: 400 })
      const read = readPost(init.body)
      posts.push(read.then(({ metadata }) => ({ keepalive: init.keepalive === true, metadata })))
      const { metadata, frames } = await read
      if (!metadata.streamResponse) return new Response('ok')
      const reconcile = decode(frames.subarray(4) as Uint8Array<ArrayBuffer>)
      assert(reconcile.tag === TAG.RECONCILE)
      const { sessionId, open } = reconcile.payload
      return answerOpen({ connId: metadata.connId, sessionId, ix: defined(open[0]).ix })
    }
    const ended = Promise.withResolvers<void>()
    const channel = fakeMuxChannel({ _onEnded: () => ended.resolve(), _onConnectionLost: () => ended.resolve() })
    ClientConnection.getOrCreate(channel, {
      transports: [CHANNEL_TRANSPORT.SSE],
      fetch: fetchImpl,
      connectionKey: crypto.randomUUID(),
      session: new Session({ url: 'http://test.local/_telefunc' }),
    })
    const closes = async () => (await Promise.all(posts)).filter(({ metadata }) => metadata.close === true)
    return { ended: ended.promise, closes }
  }

  /** An event stream the page reads, and what the server sends on it. */
  function eventStream() {
    let downstream!: ReadableStreamDefaultController<Uint8Array>
    const response = new Response(new ReadableStream<Uint8Array>({ start: (c) => void (downstream = c) }), {
      headers: { 'Content-Type': 'text/event-stream' },
    })
    const send = (frame: Uint8Array<ArrayBuffer>) =>
      downstream.enqueue(enc.encode(`data: ${uint8ArrayToBase64url(frame)}\n\n`))
    return { response, send, cut: () => downstream.error(new TypeError('network error')) }
  }

  test('a connection whose channels all ended, then whose event stream the browser cut, says its page left', async () => {
    const stream = eventStream()
    let open!: { connId: unknown; sessionId: string; ix: number }
    const page = connect((answered) => {
      open = answered
      return stream.response
    })
    await vi.waitFor(() => expect(open).toBeDefined())
    // The server has none of the page's channels: its one channel ends.
    const reconciled = encode.reconciled({
      sessionId: open.sessionId,
      open: [],
      reconnectTimeout: 60_000,
      idleTimeout: 60_000,
      pingInterval: 100_000,
      maxFrameBytes: 1_000_000,
      creditWindow: 1_000_000,
      sseFlushThrottle: 300,
      ssePostIdleFlushDelay: 50,
      transports: [CHANNEL_TRANSPORT.SSE],
    })
    for (const frame of [encode.attachResult(open.ix, null), reconciled]) stream.send(frame)
    await page.ended

    stream.cut()
    await vi.waitFor(async () => expect(await page.closes()).toHaveLength(1))
    expect(await page.closes()).toEqual([
      {
        keepalive: true,
        metadata: { connId: open.connId, close: true, hold: { sessionId: open.sessionId, attempt: 1 } },
      },
    ])
  })

  test('a connection whose session the server ended on its event stream sends no close', async () => {
    const stream = eventStream()
    const page = connect(() => stream.response)
    stream.send(encode.end(wireEnd(frameRefusal('unreadable', undefined))))
    await page.ended
    expect(await page.closes()).toEqual([])
  })

  test('a connection whose event stream the server refused to open sends no close', async () => {
    const page = connect(() => new Response(null, { status: 403 }))
    await page.ended
    expect(await page.closes()).toEqual([])
  })
})
