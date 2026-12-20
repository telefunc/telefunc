import { afterEach, describe, expect, test, vi } from 'vitest'

import {
  CHANNEL_RECONNECT_INITIAL_DELAY_MS,
  CHANNEL_TRANSPORT,
  RECONCILE_TIMEOUT_MS,
  SSE_FLUSH_THROTTLE_MS,
} from '../../constants.js'
import { encodeSseRequest } from '../../wire/envelope.js'
import { decode, encode, type DecodedFrame } from '../../wire/frame.js'
import { TAG } from '../../wire/tags.js'
import { assert } from '../../../utils/assert.js'
import { ClientConnection } from './ClientConnection.js'
import { Session } from './Session.js'
import { SseTransport } from './SseTransport.js'
import type { SseTransportOwner } from './WireLifecycle.js'
import { fakeMuxChannel } from './fakeMuxChannel.fixture.js'
import { ClientChannel } from './ClientChannel.js'
import { ServerChannel } from '../server/ServerChannel.js'
import { getChannelMux } from '../server/ChannelMux.js'
import { handleSseChannelRequest } from '../server/sse.js'
import { BYTES_AXIS } from '../../flowControl/credit.js'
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

/** The frames a batch POST's `body` carries, past its metadata, each a view of the body. */
function batchFrames(body: Uint8Array<ArrayBuffer>): Uint8Array<ArrayBuffer>[] {
  const view = new DataView(body.buffer, body.byteOffset, body.byteLength)
  const frames: Uint8Array<ArrayBuffer>[] = []
  for (let at = 4 + view.getUint32(0); at < body.length; at += 4 + view.getUint32(at))
    frames.push(body.subarray(at + 4, at + 4 + view.getUint32(at)))
  return frames
}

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
    const frames = batchFrames(body)
    const tags = frames.map((frame) => defined(frame[0]))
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
    const { transport, opened, posts, refuseNext } = cappedTransport(Infinity, { isStalled: (ix) => ix === 2 })
    try {
      transport.start()
      await opened
      refuseNext({ status: 503, headers: { 'Retry-After': '1' } })
      grant(transport)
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

describe('SSE batch POSTs behind a size cap, on the server', () => {
  type Post = { frames: DecodedFrame[]; status: number | null }
  /** The page and the server, a proxy between them: each batch POST goes through `proxy`, which hands it to the server
   *  with `toServer`. `open` opens a channel on both ends. */
  function onServer(proxy: (frames: DecodedFrame[], toServer: () => Promise<Response>) => Promise<Response>) {
    const posts: Post[] = []
    const fetchImpl = (async (url: string, init: RequestInit) => {
      // The proxy refuses a streaming upload: the page sends in batch POSTs.
      if (!(init.body instanceof Blob)) return new Response(null, { status: 400 })
      const body = new Uint8Array(await init.body.arrayBuffer())
      const frames = batchFrames(body).map(decode)
      const toServer = async () => {
        const answer = await handleSseChannelRequest(new Request(url, { ...init, body }), undefined)
        return new Response(answer.body as BodyInit, {
          status: answer.statusCode,
          headers: [['Content-Type', answer.contentType], ...answer.headers],
        })
      }
      if (new Headers(init.headers).get('Accept') === 'text/event-stream') return toServer()
      const post: Post = { frames, status: null }
      posts.push(post)
      const answer = await proxy(frames, toServer)
      post.status = answer.status
      return answer
    }) as unknown as typeof fetch
    const connection = {
      transports: [CHANNEL_TRANSPORT.SSE],
      fetchImpl,
      session: new Session({ url: 'http://test.local/_telefunc', perCall: false }),
      connectionKey: crypto.randomUUID(),
    }
    const open = (server: ServerChannel<string, string>) => {
      getChannelMux().registerChannel(server)
      return new ClientChannel<string, string>({ channelId: server.id, connection })
    }
    return { posts, open }
  }
  /** Whether `frames` carry a demand for channel `ix`'s credit, of `axes` if given. */
  const asks = (frames: DecodedFrame[], ix: number, axes?: number) =>
    frames.some(
      (frame) =>
        frame.tag === TAG.RECEIPT_REQ &&
        frame.demand?.rows.some((row) => row.ix === ix && (axes === undefined || row.axes === axes)),
    )
  /** The seqs of channel `ix`'s data that `frames` carry. */
  const seqs = (frames: DecodedFrame[], ix: number) =>
    frames.flatMap((frame) => (frame.tag === TAG.BINARY && frame.index === ix ? [frame.seq] : []))
  /** The index of the channel whose data the first of `posts` carries. */
  const channelOf = (posts: Post[]) =>
    vi.waitFor(() => defined(posts.flatMap(({ frames }) => frames).find((frame) => frame.tag === TAG.BINARY)).index)
  /** 32 sends of 64 KiB: the last runs out of the initial 2 MiB credit, and its demand goes beside the data. */
  const sendAll = (channel: ClientChannel<string, string>) => {
    for (let i = 0; i < 32; i++) channel.sendBinary(new Uint8Array(64 * 1024)).catch(() => {})
  }

  test.each([undefined, 1])(
    'a demand that rode a POST refused for its size, Retry-After %s, goes again no sooner than the data it rode with',
    async (retryAfterS) => {
      const headers = retryAfterS === undefined ? undefined : { 'Retry-After': String(retryAfterS) }
      let refused = false
      const { posts, open } = onServer(async (frames, toServer) => {
        if (refused || !frames.some((frame) => frame.tag === TAG.RECEIPT_REQ && frame.demand !== null))
          return toServer()
        refused = true
        return new Response('', { status: 413, headers })
      })
      // The server reads nothing till the end: no grant comes to cancel the demand.
      const reads = Promise.withResolvers<void>()
      let read = 0
      const server = new ServerChannel<string, string>({ id: crypto.randomUUID() })
      server.listenBinary(async () => {
        await reads.promise
        read++
      })
      const channel = open(server)
      try {
        await channel.opened
        sendAll(channel)
        const ix = await channelOf(posts)
        const taken = () => posts.filter(({ status }) => status === 200)
        await vi.waitFor(() => expect(taken().some(({ frames }) => asks(frames, ix))).toBe(true), { timeout: 3_000 })
        expect(posts.filter(({ status }) => status === 413).map(({ frames }) => asks(frames, ix))).toEqual([true])
        const accepted = taken().flatMap(({ frames }) => frames)
        const lastData = accepted.findIndex((f) => f.tag === TAG.BINARY && f.index === ix && f.seq === 32)
        const demand = accepted.findIndex((f) => asks([f], ix, BYTES_AXIS))
        expect(lastData).not.toBe(-1)
        expect(demand).toBeGreaterThan(lastData)
        reads.resolve()
        await vi.waitFor(() => expect(read).toBe(32))
      } finally {
        channel.abort()
      }
    },
  )

  test.each([undefined, 1])(
    'a channel the server ended while its POST was out sends nothing more once a proxy refuses it for its size, Retry-After %s',
    async (retryAfterS) => {
      const headers = retryAfterS === undefined ? undefined : { 'Retry-After': String(retryAfterS) }
      const refusal = Promise.withResolvers<void>()
      const out = Promise.withResolvers<void>()
      let refused = false
      const { posts, open } = onServer(async (frames, toServer) => {
        if (refused || !frames.some((frame) => frame.tag === TAG.RECEIPT_REQ && frame.demand !== null))
          return toServer()
        refused = true
        out.resolve()
        await refusal.promise
        return new Response('', { status: 413, headers })
      })
      const server = new ServerChannel<string, string>({ id: crypto.randomUUID() })
      const sibling = new ServerChannel<string, string>({ id: crypto.randomUUID() })
      sibling.listen((value) => `got:${value}`)
      const channel = open(server)
      const other = open(sibling)
      try {
        await Promise.all([channel.opened, other.opened])
        sendAll(channel)
        await out.promise
        const ix = await channelOf(posts)
        server.abort('cancelled')
        expect(await channel.closed).toBeInstanceOf(Error)
        vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout'] })
        refusal.resolve()
        const refusedAt = posts.length
        const answered = other.send('ok', { ack: true })
        // Past the POST throttle and the wait the refusal asked for: its data and demand would have gone again.
        await vi.advanceTimersByTimeAsync(1_000 * (retryAfterS ?? 0) + SSE_FLUSH_THROTTLE_MS + 100)
        expect(await answered).toBe('got:ok')
        const after = posts.slice(refusedAt).map(({ frames }) => frames)
        expect(after.some((frames) => seqs(frames, ix).length > 0 || asks(frames, ix))).toBe(false)
      } finally {
        vi.useRealTimers()
        other.abort()
      }
    },
  )
})
