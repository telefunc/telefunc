// The order a page's batched SSE wire hands its channels' waiting frames in around a RECONCILED. A REAL ClientChannel and
// its connection open over the page's own `fetch` against a scripted HTTP server, which answers each RECONCILE when the
// test says.
import { afterEach, beforeEach, expect, onTestFinished, test } from 'vitest'
import { createServer, type IncomingMessage, type Server, type ServerResponse } from 'node:http'
import { setTimeout } from 'node:timers/promises'
import { ClientChannel } from './ClientChannel.js'
import { decode, encode } from '../../wire/frame.js'
import { TAG } from '../../wire/tags.js'
import { parseSseRequestMetadata } from '../../wire/envelope.js'
import { FrameReader } from '../../wire/FrameReader.js'
import { uint8ArrayToBase64url } from '../../wire/base64url.js'
import { WIRE_MAX_RAW_FRAME_BYTES } from '../../constants.js'

/** Waits until `done`, failing after `ms` with what didn't come. */
async function within(ms: number, what: string, done: () => boolean) {
  const until = performance.now() + ms
  while (!done()) {
    if (performance.now() > until) throw new Error(`No ${what} within ${ms} ms`)
    await setTimeout(20)
  }
}

type Decoded = ReturnType<typeof decode>
let server: Server
let url: string
let key: string
let stream: ServerResponse | null
/** How many SSE streams the page opened. */
let streams: number
/** Whether the server refuses the next batch POST that carries data, so the page abandons its wire. */
let refusesData: boolean
let session: string
let reconciles: Decoded[]
/** The channel, seq and tag of each data and ABORT frame, in the order the server got them. */
let arrived: { index: number; seq: number; tag: number }[]
let channels: ClientChannel[]

function push(frame: Uint8Array) {
  stream?.write(`data: ${uint8ArrayToBase64url(frame as Uint8Array<ArrayBuffer>)}\n\n`)
}
/** The RECONCILED that attaches channels `ixes` with nothing received yet, its batch POSTs flushed after 50 ms. */
function reconciled(ixes: number[]) {
  push(
    encode.reconciled({
      sessionId: session,
      open: ixes.map((ix) => ({ ix, lastSeq: 0 })),
      reconnectTimeout: 60_000,
      idleTimeout: 60_000,
      pingInterval: 100_000,
      maxFrameBytes: WIRE_MAX_RAW_FRAME_BYTES,
      creditWindow: 1_000_000,
      sseFlushThrottle: 50,
      ssePostIdleFlushDelay: 20,
      transports: ['sse'],
    }),
  )
}
/** Records what a request carried: its RECONCILE, and its data frames. */
function record(frames: Decoded[]) {
  for (const frame of frames) {
    if (frame.tag === TAG.RECONCILE) reconciles.push(frame)
    if (frame.tag === TAG.TEXT || frame.tag === TAG.ABORT)
      arrived.push({ index: frame.index, seq: frame.seq, tag: frame.tag })
  }
}
async function answer(req: IncomingMessage, res: ServerResponse): Promise<void> {
  if (req.headers['transfer-encoding'] === 'chunked') return void res.end()
  const reader = new FrameReader(req)
  const metadata = await reader.readFrame(WIRE_MAX_RAW_FRAME_BYTES)
  const { kind } = parseSseRequestMetadata(JSON.parse(new TextDecoder().decode(metadata!)))
  const frames: Decoded[] = []
  for (let frame; (frame = await reader.readFrame(WIRE_MAX_RAW_FRAME_BYTES)) !== null; ) frames.push(decode(frame))
  if (kind === 'batch' && refusesData && frames.some(({ tag }) => tag === TAG.TEXT)) {
    refusesData = false
    res.writeHead(503)
    return void res.end()
  }
  record(frames)
  if (kind === 'streamResponse') {
    res.writeHead(200, { 'Content-Type': 'text/event-stream' })
    res.write(': open\n\n')
    stream = res
    streams++
    return
  }
  res.end()
}
beforeEach(async () => {
  key = crypto.randomUUID()
  session = crypto.randomUUID()
  stream = null
  streams = 0
  refusesData = false
  reconciles = []
  arrived = []
  channels = []
  server = createServer((req, res) => void answer(req, res))
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve))
  const address = server.address()
  if (address === null || typeof address === 'string') throw new Error('no port')
  url = `http://127.0.0.1:${address.port}`
})
afterEach(async () => {
  for (const channel of channels) channel.abort()
  stream?.end()
  server.closeAllConnections()
  await new Promise((resolve) => server.close(resolve))
})
function open() {
  const channel = new ClientChannel({
    channelId: crypto.randomUUID(),
    connection: { telefuncUrl: `${url}/_telefunc`, transports: ['sse'], connectionKey: key },
  })
  channels.push(channel)
  return channel
}
/** A message of `bytes`: a 70 KiB one fills a batch POST's room. */
const message = (bytes: number) => 'x'.repeat(bytes)
/** The seqs of channel `ix`'s data frames, in the order they arrived. */
const seqsOf = (ix: number) => arrived.filter((a) => a.index === ix && a.tag === TAG.TEXT).map((a) => a.seq)
/** The page's `fetch` from here on runs `inFetch.run`, once set, from inside its next batch POST, as an app's `fetch`
 *  wrapper may. */
function wrapFetch(): { run: (() => void) | null } {
  const pageFetch = globalThis.fetch
  const inFetch: { run: (() => void) | null } = { run: null }
  globalThis.fetch = ((input: RequestInfo | URL, init?: RequestInit & { duplex?: 'half' }) => {
    const { run } = inFetch
    if (run && init?.duplex === undefined) {
      inFetch.run = null
      run()
    }
    return pageFetch(input, init)
  }) as typeof fetch
  onTestFinished(() => {
    globalThis.fetch = pageFetch
  })
  return inFetch
}

// A RECONCILED that releases two of A's frames while a channel registered meanwhile owes a follow-up RECONCILE: A's
// later frame waits behind the one the POST had no room for, as the server drops a frame that arrives behind a later
// one of its channel.
test(
  "a channel's frames go in order around a follow-up RECONCILE carried behind them",
  { timeout: 20_000 },
  async () => {
    const a = open()
    await within(3000, 'open', () => stream !== null)
    void a.send(message(70 * 1024))
    void a.send(message(128))
    const b = open()
    void b.send(message(128))
    void a.send(message(128))
    reconciled([0])
    await within(5000, 'follow-up RECONCILE', () => reconciles.length >= 2)
    reconciled([1])
    await within(5000, "A's three frames and B's", () => seqsOf(0).length >= 3 && seqsOf(1).length >= 1)
    expect({ a: seqsOf(0), b: seqsOf(1) }).toEqual({ a: [1, 2, 3], b: [1] })
  },
)

// The open carries A's frame and leaves B's waiting for room; the RECONCILED attaches A alone, so the server awaits B.
test(
  'a frame the open left waiting goes once the server attaches its channel, not when room frees',
  { timeout: 20_000 },
  async () => {
    const a = open()
    const b = open()
    void a.send(message(70 * 1024))
    void b.send(message(128))
    await within(3000, 'open', () => stream !== null)
    reconciled([0])
    await setTimeout(200)
    void a.send(message(128))
    await within(5000, "A's second frame", () => seqsOf(0).length >= 2)
    await setTimeout(500)
    const beforeAttach = seqsOf(1)
    push(encode.attachResult(1, 0))
    await within(5000, "B's frame after its ATTACH_RESULT", () => seqsOf(1).length >= 1)
    expect({ beforeAttach, after: seqsOf(1) }).toEqual({ beforeAttach: [], after: [1] })
    expect(seqsOf(0)).toEqual([1, 2])
  },
)

// A RECONCILED releases three of A's frames; the first fills its POST, which the page's `fetch` sends at once, and the
// app sends on A from inside that `fetch`.
test(
  "a send made from inside the page's fetch goes behind the frames a RECONCILED still hands",
  { timeout: 20_000 },
  async () => {
    const inFetch = wrapFetch()
    const a = open()
    await within(3000, 'open', () => stream !== null)
    void a.send(message(70 * 1024))
    void a.send(message(128))
    void a.send(message(128))
    inFetch.run = () => void a.send(message(64))
    reconciled([0])
    await within(5000, "A's four frames", () => seqsOf(0).length >= 4)
    expect(seqsOf(0)).toEqual([1, 2, 3, 4])
  },
)

// As the RECONCILED hands A's frame that fills its POST, the app aborts B, whose lossy frame waits behind it, and sends
// a lossy frame on C and aborts it, from inside the page's `fetch`: each ABORT takes the place of its channel's frame.
test(
  "an abort made from inside the page's fetch takes the place of a lossy frame still to hand",
  { timeout: 20_000 },
  async () => {
    const inFetch = wrapFetch()
    const a = open()
    const b = open()
    const c = open()
    await within(3000, 'open', () => stream !== null)
    void a.send(message(70 * 1024))
    void b.send('superseded', { lossy: true })
    inFetch.run = () => {
      b.abort('ended')
      void c.send('superseded', { lossy: true })
      c.abort('ended')
    }
    reconciled([0, 1, 2])
    const abortsOf = () => arrived.filter(({ tag }) => tag === TAG.ABORT).length
    await within(5000, "B's and C's ABORT", () => abortsOf() >= 2)
    await setTimeout(200)
    const atServer = (ix: number) => arrived.filter(({ index }) => index === ix).map(({ tag, seq }) => ({ tag, seq }))
    expect({ b: atServer(1), c: atServer(2) }).toEqual({
      b: [{ tag: TAG.ABORT, seq: 1 }],
      c: [{ tag: TAG.ABORT, seq: 1 }],
    })
  },
)

// The page's batch POST is refused, so it abandons the wire, and A's sends meanwhile wait for the next one. Once its
// RECONCILED comes, the page aborts the abandoned wire's requests, and the app sends on A from an 'abort' listener of
// their signal, as a `fetch` wrapper may.
test(
  "a send made from an abort listener of the abandoned wire's request goes behind the frames its RECONCILED hands",
  { timeout: 20_000 },
  async () => {
    const pageFetch = globalThis.fetch
    let onAbort: (() => void) | null = null
    globalThis.fetch = ((input: RequestInfo | URL, init?: RequestInit) => {
      init?.signal?.addEventListener('abort', () => {
        const run = onAbort
        onAbort = null
        run?.()
      })
      return pageFetch(input, init)
    }) as typeof fetch
    onTestFinished(() => {
      globalThis.fetch = pageFetch
    })
    const a = open()
    await within(3000, 'open', () => stream !== null)
    reconciled([0])
    await setTimeout(100)
    refusesData = true
    void a.send(message(64))
    await within(5000, 'the second SSE stream', () => streams >= 2)
    void a.send(message(64))
    void a.send(message(64))
    onAbort = () => void a.send(message(64))
    reconciled([0])
    await within(5000, "A's four frames", () => seqsOf(0).length >= 4)
    expect(seqsOf(0)).toEqual([1, 2, 3, 4])
  },
)

// B registers on A's live wire: its RECONCILE's POST carries B's first frame and leaves the second waiting for room.
// The POST's answer frees room before the RECONCILED, which leaves B out, so the server awaits B.
test(
  'a frame a registration left waiting goes once the server attaches its channel, not when room frees',
  { timeout: 20_000 },
  async () => {
    open()
    await within(3000, 'open', () => stream !== null)
    reconciled([0])
    await setTimeout(100)
    const b = open()
    void b.send(message(70 * 1024))
    void b.send(message(128))
    await within(5000, "B's RECONCILE", () => reconciles.length >= 2)
    await setTimeout(500)
    const beforeReconciled = seqsOf(1)
    reconciled([0])
    await setTimeout(500)
    const beforeAttach = seqsOf(1)
    // The server has B's first frame, carried with its RECONCILE.
    push(encode.attachResult(1, 1))
    await within(5000, "B's frame after its ATTACH_RESULT", () => seqsOf(1).length >= 2)
    expect({ beforeReconciled, beforeAttach, after: seqsOf(1) }).toEqual({
      beforeReconciled: [1],
      beforeAttach: [1],
      after: [1, 2],
    })
  },
)

// A and B open together. The first RECONCILE carries B/1 (large) and leaves B/2 waiting (the POST is full). The
// RECONCILED attaches A, B awaited. The ATTACH_RESULT says lastSeq 0 (server lost B/1): the replay fills the first
// batch POST, whose `fetch` the app sends B/3 from. B/2 must arrive before B/3.
test(
  "a buffered frame goes behind the replay and ahead of a send from inside the page's fetch on ATTACH_RESULT",
  { timeout: 20_000 },
  async () => {
    const inFetch = wrapFetch()
    open()
    const b = open()
    void b.send(message(70 * 1024))
    void b.send(message(128))
    await within(3000, 'open', () => stream !== null)
    const before = seqsOf(1).length
    inFetch.run = () => void b.send(message(64))
    reconciled([0])
    push(encode.attachResult(1, 0))
    await within(5000, "B's three replayed frames", () => seqsOf(1).length - before >= 3)
    expect(seqsOf(1).slice(before)).toEqual([1, 2, 3])
  },
)

// B registers on A's live wire and aborts at once, so A's next frame waits behind B's ABORT for B's RECONCILE, whose
// POST the page's `fetch` sends at once; the app sends on A from inside that `fetch`.
test(
  "a send made from inside the page's fetch goes behind the frames a registration's RECONCILE carries",
  { timeout: 20_000 },
  async () => {
    const inFetch = wrapFetch()
    const a = open()
    await within(3000, 'open', () => stream !== null)
    reconciled([0])
    void a.send(message(64))
    await within(5000, "A's first frame", () => seqsOf(0).length >= 1)
    const b = open()
    b.abort('ended')
    void a.send(message(64))
    inFetch.run = () => void a.send(message(64))
    await within(5000, "A's three frames", () => seqsOf(0).length >= 3)
    expect(seqsOf(0)).toEqual([1, 2, 3])
  },
)
