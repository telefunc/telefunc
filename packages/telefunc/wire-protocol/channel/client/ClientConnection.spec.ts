import { afterEach, describe, expect, test, vi } from 'vitest'

import {
  CHANNEL_RECONNECT_INITIAL_DELAY_MS,
  CHANNEL_TRANSPORT,
  RECONCILE_TIMEOUT_MS,
  WIRE_MAX_RAW_FRAME_BYTES,
} from '../../constants.js'
import { encodeSseRequest } from '../../wire/envelope.js'
import { encodeSseEvent } from '../../wire/SseEvents.js'
import { decode, encode } from '../../wire/frame.js'
import { TAG } from '../../wire/tags.js'
import { assert } from '../../../utils/assert.js'
import { ClientConnection } from './ClientConnection.js'
import { Session } from './Session.js'
import { SseTransport } from './SseTransport.js'
// Loaded ahead: fake timers don't wait for an import.
import './WireLifecycle.js'
import type { SseTransportOwner } from './WireLifecycle.js'
import { fakeMuxChannel } from './fakeMuxChannel.fixture.js'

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
      fetchImpl,
      session: new Session({ url: 'http://test.local/_telefunc', perCall: false }),
      connectionKey: crypto.randomUUID(),
    })

    // `start()` defers the first openStream by one reconcile window; let it connect.
    await vi.advanceTimersByTimeAsync(100)
    expect(getSseDownstreamOpens()).toBe(1)

    // A silent downstream never completes RECONCILE. The first-reply deadline must reopen it.
    await vi.advanceTimersByTimeAsync(RECONCILE_TIMEOUT_MS + CHANNEL_RECONNECT_INITIAL_DELAY_MS + 500)
    expect(getSseDownstreamOpens()).toBeGreaterThanOrEqual(2)
  })
})

describe('a server that no longer has the channel', () => {
  test('the channel ends with an error that says why the server may not have it', async () => {
    const sessionId = crypto.randomUUID()
    const streams: ReadableStreamDefaultController<Uint8Array>[] = []
    // The first wire attaches the channel, and the next one reaches a server that restarted.
    const fetchImpl: typeof fetch = async (_input, init) => {
      if (new Headers(init?.headers).get('Accept') !== 'text/event-stream') return new Response('')
      const open = streams.length === 0 ? [{ ix: 0, lastSeq: 0 }] : []
      const reconciled = encode.reconciled({
        sessionId,
        open,
        reconnectTimeout: 60_000,
        idleTimeout: 0,
        pingInterval: 100_000,
        maxFrameBytes: WIRE_MAX_RAW_FRAME_BYTES,
        creditWindow: 1_000_000,
        sseFlushThrottle: 300,
        ssePostIdleFlushDelay: 50,
        transports: [CHANNEL_TRANSPORT.SSE],
      })
      const body = new ReadableStream<Uint8Array>({
        start(controller) {
          streams.push(controller)
          controller.enqueue(encodeSseEvent(reconciled))
        },
      })
      return new Response(body, { headers: { 'Content-Type': 'text/event-stream' } })
    }
    const onConnectionLost = vi.fn<(err: Error) => void>()
    const onOpen = vi.fn()
    const channel = { ...fakeMuxChannel({ _onConnectionLost: onConnectionLost }), _onTransportOpen: onOpen }
    ClientConnection.getOrCreate(channel, {
      transports: [CHANNEL_TRANSPORT.SSE],
      fetchImpl,
      session: new Session({ url: 'http://test.local/_telefunc', perCall: false }),
      connectionKey: crypto.randomUUID(),
    })
    await vi.waitFor(() => expect(onOpen).toHaveBeenCalledOnce())
    expect(onConnectionLost).not.toHaveBeenCalled()

    streams[0]?.close()
    await vi.waitFor(() => expect(onConnectionLost).toHaveBeenCalledOnce(), { timeout: 5_000 })
    const err = onConnectionLost.mock.lastCall?.[0]
    expect(err).toMatchObject({ name: 'NetworkError', isChannel: true })
    expect(err?.message).toMatch(/the server restarted.*config\.channel\.reconnectTimeout.*sticky sessions/)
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
  let refusal: Response | null = null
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
    let status = 200
    if (body.length > limit) status = 413
    const answer = refusal ?? new Response('', { status })
    refusal = null
    if (!init.keepalive) posts.push({ bytes: body.length, status: answer.status, frames, tags })
    return answer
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
    session: new Session({ url: 'http://test.local/_telefunc', perCall: false }),
    fetchImpl,
    userHeaders: undefined,
    owner,
  })
  /** The size of a POST that carries `frames` alone. */
  const postBytes = (frames: Uint8Array<ArrayBuffer>[]) => encodeSseRequest({ connId }, frames).size
  const refuseNext = (answerInit: ResponseInit) => {
    refusal = new Response('offline', answerInit)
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
  if (frame.tag === TAG.BARRIER) return 'barrier'
  return `tag ${frame.tag}`
}

describe('SSE batch POSTs behind a size cap', () => {
  const limit = 16 * 1024
  /** Channel 1's grant, which rides the next POST. */
  const grant = (transport: SseTransport) =>
    transport.link.ingress.grant(
      1,
      () => ({ ix: 1, lastSeq: 1, byteLimit: 2_500_000, msgLimit: 101 }),
      'acknowledgement',
    )
  /** Channel 2's data that fills a POST alone. */
  const fillingPost = (postBytes: (frames: Uint8Array<ArrayBuffer>[]) => number) =>
    encode.binary(2, new Uint8Array(limit - postBytes([encode.binary(2, new Uint8Array(0), 1)])), 1)

  test.each(['text/html', 'text/plain'])('a nonempty %s reply to a POST counts as a refusal', async (type) => {
    const onTransportRefused = vi.fn(() => true)
    const { transport, opened, refuseNext } = cappedTransport(limit, { onTransportRefused })
    try {
      transport.start()
      await opened
      refuseNext({ status: 200, headers: { 'Content-Type': type } })
      transport.sendFrame({ kind: 'data', frame: encode.binary(2, new Uint8Array(1), 1) })
      await vi.waitFor(() => expect(onTransportRefused).toHaveBeenCalledOnce())
    } finally {
      transport.dispose()
    }
  })

  test('a grant that rode a POST refused for its size rides the next one, and causes none', async () => {
    const { transport, opened, posts, postBytes } = cappedTransport(limit, { learned: Infinity })
    try {
      transport.start()
      await opened
      const data = fillingPost(postBytes)
      grant(transport)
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
    vi.useFakeTimers({ toFake: ['performance', 'setTimeout', 'clearTimeout'] })
    const { transport, opened, posts, refuseNext } = cappedTransport(Infinity, { isStalled: (ix) => ix === 2 })
    try {
      transport.start()
      await vi.advanceTimersByTimeAsync(100)
      await opened
      refuseNext({ status: 503, headers: { 'Retry-After': '1' } })
      grant(transport)
      transport.sendFrame({ kind: 'data', frame: encode.binary(2, new Uint8Array(1), 1) })
      await vi.advanceTimersByTimeAsync(100)
      expect(posts).toHaveLength(1)
      // Past the throttle and the idle delay, within the second the answer asked to wait.
      await vi.advanceTimersByTimeAsync(450)
      expect(posts).toHaveLength(1)
      await vi.advanceTimersByTimeAsync(550)
      expect(posts.map(({ status, frames }) => [status, frames.map(nameOf)])).toEqual([
        [503, ['binary 2', 'grant']],
        [200, ['binary 2', 'grant']],
      ])
    } finally {
      transport.dispose()
      vi.useRealTimers()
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
      grant(transport)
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

  test('an upgrade whose barrier passes a POST beside a grant waiting to ride puts it through', async () => {
    const barrier = encode.barrier(2)
    const rows = Array.from({ length: 25 }, (_, ix) => ({ ix, lastSeq: 1, byteLimit: 2_500_000, msgLimit: 101 }))
    const grant = encode.receipt({ frontier: 0, timing: null, released: [], rows })
    // The proxy takes a POST of the grant or of the barrier, not of both.
    const bytesOf = (frames: Uint8Array<ArrayBuffer>[]) =>
      encodeSseRequest({ connId: crypto.randomUUID() }, frames).size
    const { transport, opened, posts } = cappedTransport(bytesOf([grant, barrier]) - 1)
    try {
      transport.start()
      await opened
      for (const row of rows) transport.link.ingress.grant(row.ix, () => row, 'acknowledgement')
      transport.seal(barrier)
      await vi.waitFor(() => expect(posts.some(({ tags }) => tags.includes(TAG.BARRIER))).toBe(true))
      expect(posts.map(({ status, frames }) => [status, frames.map(nameOf)])).toEqual([
        [200, ['grant']],
        [200, ['barrier']],
      ])
    } finally {
      transport.dispose()
    }
  })

  test('grants that fit a POST only in halves, ahead of a sealed barrier, go in POSTs of their own, the release last', async () => {
    const barrier = encode.barrier(2)
    const rows = Array.from({ length: 49 }, (_, ix) => ({ ix, lastSeq: 1, byteLimit: 2_500_000, msgLimit: 101 }))
    const half = encode.receipt({ frontier: 0, timing: null, released: [], rows: rows.slice(0, 25) })
    // The proxy takes a POST of 25 grants and the barrier, not of more: the barrier waits for the rest, and the release,
    // which fits beside 24 of them, for the last of them.
    const bytesOf = (frames: Uint8Array<ArrayBuffer>[]) =>
      encodeSseRequest({ connId: crypto.randomUUID() }, frames).size
    const { transport, opened, posts } = cappedTransport(bytesOf([half, barrier]))
    try {
      transport.start()
      await opened
      for (const row of rows) transport.link.ingress.grant(row.ix, () => row, 'acknowledgement')
      transport.link.ingress.release(77)
      transport.seal(barrier)
      await vi.waitFor(() => expect(posts.some(({ tags }) => tags.includes(TAG.BARRIER))).toBe(true))
      expect(posts.map(({ status, frames }) => [status, frames.map(nameOf)])).toEqual([
        [200, ['grant']],
        [200, ['grant', 'barrier']],
      ])
      const receipts = posts.map(({ frames }) => decode(frames[0] as Uint8Array<ArrayBuffer>))
      assert(receipts.every((receipt) => receipt.tag === TAG.RECEIPT))
      expect(receipts.flatMap((receipt) => receipt.rows)).toEqual(rows)
      expect(receipts.map((receipt) => receipt.released)).toEqual([[], [77]])
    } finally {
      transport.dispose()
    }
  })
})
