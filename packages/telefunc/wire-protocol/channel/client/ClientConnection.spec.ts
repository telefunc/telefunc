import { afterEach, describe, expect, test, vi } from 'vitest'

import { CHANNEL_RECONNECT_INITIAL_DELAY_MS, CHANNEL_TRANSPORT, RECONCILE_TIMEOUT_MS } from '../../constants.js'
import { encodeSseRequest } from '../../wire/envelope.js'
import { decode, encode } from '../../wire/frame.js'
import { TAG } from '../../wire/tags.js'
import { assert } from '../../../utils/assert.js'
import { createDeferred } from '../../../utils/createDeferred.js'
import { ClientConnection } from './ClientConnection.js'
import { SseTransport } from './SseTransport.js'
import type { SseTransportOwner } from './WireLifecycle.js'
import { fakeMuxChannel } from './fakeMuxChannel.fixture.js'
import { uint8ArrayToBase64url } from '../../wire/base64url.js'
import { ProtocolViolationError } from '../../wire/protocolViolation.js'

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

  test("a RECONCILE_TAKEN, which no SSE RECONCILE awaits, is reported as the server's protocol violation", async () => {
    vi.useFakeTimers()
    const { fetchImpl, downstreams } = createStalledTransport()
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

    ClientConnection.getOrCreate('http://test.local/_telefunc', fakeMuxChannel(), {
      transports: [CHANNEL_TRANSPORT.SSE],
      fetchImpl,
      connectionKey: crypto.randomUUID(),
    })
    await vi.advanceTimersByTimeAsync(100)
    const [downstream] = downstreams
    assert(downstream)
    const event = `data: ${uint8ArrayToBase64url(encode.reconcileTaken() as Uint8Array<ArrayBuffer>)}\n\n`
    downstream.deliver(new TextEncoder().encode(event))
    await vi.advanceTimersByTimeAsync(100)
    expect(reported).toEqual([new ProtocolViolationError('RECONCILE_TAKEN without a RECONCILE that awaits it')])
    vi.restoreAllMocks()
  })
})

/** A batch SSE transport behind a proxy that refuses a POST body past `limit` with a 413, which the connection learns
 *  from as its own does, starting from `learned`. Records each POST's size, answer, frames and tags as it arrives;
 *  `holdNext` holds the answer to the next one till its release, and `refuseNext` answers it with `refusal`. */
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
  let held: Promise<void> | null = null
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
    const answer = held
    held = null
    await answer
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
    telefuncUrl: 'http://test.local/_telefunc',
    fetchImpl,
    userHeaders: undefined,
    owner,
  })
  /** The size of a POST that carries `frames` alone. */
  const postBytes = (frames: Uint8Array<ArrayBuffer>[]) => encodeSseRequest({ connId }, frames).size
  /** Holds the answer to the next POST: the returned function releases it. */
  const holdNext = () => {
    const release = createDeferred()
    held = release.promise
    return () => release.resolve()
  }
  const refuseNext = (answerInit: ResponseInit) => {
    refusal = answerInit
  }
  return { transport, opened: opened.promise, posts, postBytes, learned: () => learned, holdNext, refuseNext }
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

/** Runs the microtasks queued so far, and those they queue: a channel's demand goes as its task ends. */
const endTask = () => new Promise<void>((resolve) => setTimeout(resolve))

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

  test("a credit demand ahead of another channel's data, which fills a POST alone, goes in a POST the proxy takes", async () => {
    const { transport, opened, posts, postBytes, learned } = cappedTransport(limit)
    try {
      transport.start()
      await opened
      const data = fillingPost(postBytes)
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

  test('a grant that rides and finds the POST full rides the next one, and causes none', async () => {
    const { transport, opened, posts, postBytes } = cappedTransport(limit)
    try {
      transport.start()
      await opened
      const data = fillingPost(postBytes)
      expect(postBytes([data])).toBe(limit)
      transport.sendFrame({ kind: 'acknowledgement', frame: grant })
      transport.sendFrame({ kind: 'data', frame: data })
      await vi.waitFor(() => expect(posts).toHaveLength(1))
      // Past the throttle and the idle delay: a POST the grant caused would be out.
      await new Promise((resolve) => setTimeout(resolve, 450))
      expect(posts.map(({ frames }) => frames.map(nameOf))).toEqual([['binary 2']])
      transport.sendFrame({ kind: 'data', frame: encode.binary(2, new Uint8Array(1), 2) })
      await vi.waitFor(() => expect(posts).toHaveLength(2))
      expect(posts[1]?.frames.map(nameOf)).toEqual(['binary 2', 'grant'])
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

describe('an SSE batch POST whose body was built while the one before was out', () => {
  test('carries the frames its POST took, in their order, where a demand went behind the data', async () => {
    const { transport, opened, posts, holdNext } = cappedTransport(Infinity, { isStalled: (ix) => ix === 1 })
    try {
      transport.start()
      await opened
      const release = holdNext()
      transport.sendFrame({ kind: 'data', frame: encode.binary(9, new Uint8Array(1), 1) })
      await vi.waitFor(() => expect(posts).toHaveLength(1))
      // While that POST is out: channel 1, stalled since a loss, sends and runs out of credit, then channel 2, which
      // isn't, whose demand brings what waits to the MiB the body is built ahead by (`SSE_FOLD_BYTES`); then channel 3
      // changes what it wants.
      const demand = encode.receiptReq(1, { baseRttUs: 0, rows: [{ ix: 1, axes: 1 }] }).byteLength
      const stalled = encode.binary(1, new Uint8Array(100), 1)
      const empty = encode.binary(2, new Uint8Array(0), 1).byteLength
      const live = encode.binary(2, new Uint8Array(1024 * 1024 - 1 - stalled.byteLength - demand - empty), 1)
      transport.sendFrame({ kind: 'data', frame: stalled })
      transport.link.demands.add(1, 1)
      await endTask()
      transport.sendFrame({ kind: 'data', frame: live })
      transport.link.demands.add(2, 1)
      await endTask()
      transport.sendFrame({ kind: 'control', frame: encode.want(3, { version: 1, text: true, binary: false }) })
      release()
      await vi.waitFor(() => expect(posts).toHaveLength(3))
      // The stalled channel's data goes in a POST of its own, with every frame that isn't data.
      expect(posts.slice(1).map(({ frames }) => frames.map(nameOf))).toEqual([
        ['binary 1', 'want 3', 'demand 1', 'demand 2'],
        ['binary 2'],
      ])
    } finally {
      transport.dispose()
    }
  })
})
