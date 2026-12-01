import { afterEach, describe, expect, test, vi } from 'vitest'

import { CHANNEL_RECONNECT_INITIAL_DELAY_MS, CHANNEL_TRANSPORT, RECONCILE_TIMEOUT_MS } from '../../constants.js'
import { encodeSseRequest } from '../../wire/envelope.js'
import { encode } from '../../wire/frame.js'
import { TAG } from '../../wire/tags.js'
import { ClientConnection } from './ClientConnection.js'
import { SseTransport } from './SseTransport.js'
import type { SseTransportOwner } from './WireLifecycle.js'
import { fakeMuxChannel } from './fakeMuxChannel.fixture.js'

/** A `fetch` whose SSE downstream body emits only what a test hands it and never closes: a silently
 *  stalled stream (no error, no FIN), so the RECONCILED frame that clears `reconciling`
 *  never arrives. Counts how many times the downstream (`Accept: text/event-stream`) is
 *  opened, i.e. how many connect attempts ran. */
function createStalledTransport() {
  /** Each downstream opened, which delivers what it is handed until the page cancels it. */
  const downstreams: { deliver(chunk: Uint8Array): void }[] = []
  const fetchImpl: typeof fetch = async (_input, init) => {
    const accept = new Headers(init?.headers).get('Accept')
    let cancelled = false
    const body = new ReadableStream<Uint8Array>({
      start: (controller) => {
        if (accept !== 'text/event-stream') return
        downstreams.push({
          deliver: (chunk) => {
            if (!cancelled) controller.enqueue(chunk)
          },
        })
      },
      cancel: () => {
        cancelled = true
      },
    })
    return new Response(body, { status: 200, headers: { 'Content-Type': 'text/event-stream' } })
  }
  return { fetchImpl, downstreams, getSseDownstreamOpens: () => downstreams.length }
}

describe('SSE reconcile watchdog', () => {
  afterEach(() => {
    vi.clearAllTimers()
    vi.useRealTimers()
  })

  test('reconnects when RECONCILED never arrives on a stalled downstream', async () => {
    vi.useFakeTimers()
    const { fetchImpl, getSseDownstreamOpens } = createStalledTransport()

    ClientConnection.getOrCreate('http://test.local/_telefunc', fakeMuxChannel(), {
      transports: [CHANNEL_TRANSPORT.SSE],
      fetchImpl,
      connectionKey: crypto.randomUUID(),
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

/** A batch SSE transport behind a proxy that refuses a POST body past `limit` with a 413, which the connection learns
 *  from as its own does. Records each POST's size, answer and frame tags. */
function cappedTransport(limit: number) {
  let learned = limit
  const posts: { bytes: number; status: number; tags: number[] }[] = []
  const opened = Promise.withResolvers<void>()
  const fetchImpl: typeof fetch = async (_input, init) => {
    if (new Headers(init?.headers).get('Accept') === 'text/event-stream')
      return new Response(new ReadableStream(), { headers: { 'Content-Type': 'text/event-stream' } })
    // The proxy refuses a streaming upload: the page sends in batch POSTs.
    if (!(init?.body instanceof Blob)) return new Response(null, { status: 400 })
    const body = new Uint8Array(await init.body.arrayBuffer())
    const view = new DataView(body.buffer)
    const tags: number[] = []
    for (let at = 4 + view.getUint32(0); at < body.length; at += 4 + view.getUint32(at)) tags.push(body[at + 4]!)
    const status = body.length <= limit ? 200 : 413
    if (!init.keepalive) posts.push({ bytes: body.length, status, tags })
    return new Response('ok', { status })
  }
  const connId = crypto.randomUUID()
  const owner: SseTransportOwner = {
    get ssePostLimit() {
      return learned
    },
    onTransportTooLarge(bytes) {
      learned = Math.min(learned, Math.floor(bytes / 2))
    },
    stageInitialReconcileBatch: () => ({
      reconcileFrame: { kind: 'reconcile', frame: encode.reconcile({ sessionId: connId, attempt: 1, open: [] }) },
      movedBufferedFrames: [],
    }),
    onTransportOpen: () => opened.resolve(),
    isStalled: () => false,
    stillOwed: () => true,
    onTransportRefused: () => true,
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
    telefuncUrl: 'http://test.local/_telefunc',
    fetchImpl,
    userHeaders: undefined,
    owner,
  })
  /** The size of a POST that carries `frames` alone. */
  const postBytes = (frames: Uint8Array<ArrayBuffer>[]) => encodeSseRequest({ connId }, frames).size
  return { transport, opened: opened.promise, posts, postBytes, learned: () => learned }
}

describe('SSE batch POSTs behind a size cap', () => {
  const limit = 16 * 1024

  test("a credit demand ahead of another channel's data, which fills a POST alone, goes in a POST the proxy takes", async () => {
    const { transport, opened, posts, postBytes, learned } = cappedTransport(limit)
    try {
      transport.start()
      await opened
      const data = encode.binary(2, new Uint8Array(limit - postBytes([encode.binary(2, new Uint8Array(0), 1)])), 1)
      expect(postBytes([data])).toBe(limit)
      // Channel 1 runs out of credit, and in the same turn channel 2 sends.
      transport.link.demands.add(1, 1)
      queueMicrotask(() => transport.sendFrame({ kind: 'data', frame: data }))
      await vi.waitFor(() => expect(posts.some(({ tags }) => tags.includes(TAG.BINARY))).toBe(true))
      expect(posts.some(({ tags }) => tags.includes(TAG.RECEIPT_REQ))).toBe(true)
      expect(posts.filter(({ status }) => status !== 200)).toEqual([])
      expect(learned()).toBe(limit)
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
