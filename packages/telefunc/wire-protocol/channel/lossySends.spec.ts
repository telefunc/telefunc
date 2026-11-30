// A page's lossy sends over a real server: the values its server takes, and the batch POSTs that carry them. Then a
// carrier's grants and asks on a link it measured, on a controlled clock.

import { afterAll, afterEach, beforeAll, expect, test, vi } from 'vitest'
import { createServer, type IncomingMessage, type Server, type ServerResponse } from 'node:http'
import { Telefunc } from '../../serve/node.js'
import { config as serverConfig } from '../../node/server/serverConfig.js'
import { ServerChannel } from './server/ServerChannel.js'
import { ClientChannel } from './client/ClientChannel.js'
import { ServerBroadcast } from './server/ServerBroadcast.js'
import { ClientBroadcast } from './client/ClientBroadcast.js'
import { getChannelMux } from './server/ChannelMux.js'
import { LossyStream } from './LossyStream.js'
import { LossyCarrier } from '../flowControl/LossyCarrier.js'
import { LinkClock } from '../flowControl/LinkClock.js'
import { RoundTrips } from '../flowControl/RoundTrips.js'
import { ms32 } from '../wire/frame.js'
import { WIRE_PIECES_ACK_GAP_MS } from '../constants.js'

serverConfig.channel = { transports: ['sse', 'ws'] }

/** The page's batch POSTs: their sizes, and the limit past which the server refuses one as too large. */
const posts = { sizes: [] as number[], tooLargePast: Number.POSITIVE_INFINITY }

let server: Server
let port: number
beforeAll(async () => {
  const telefunc = new Telefunc()
  server = createServer((req: IncomingMessage, res: ServerResponse) => {
    if (req.method !== 'POST') return void telefunc.serve({ req, res })
    // The streaming upload is refused, so the page sends in batch POSTs.
    if (req.headers['transfer-encoding'] === 'chunked') return void res.writeHead(200).end('batch')
    const size = Number(req.headers['content-length'])
    if (size > posts.tooLargePast) return void res.writeHead(413, { 'retry-after': '3' }).end()
    posts.sizes.push(size)
    void telefunc.serve({ req, res })
  })
  telefunc.installWebSocket(server)
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve))
  const address = server.address()
  if (address === null || typeof address === 'string') throw new Error('no port')
  port = address.port
})
afterAll(() => {
  server.closeAllConnections()
  server.close()
})

/** A server channel that records the first four bytes of each binary value as a number, and a page channel to it. */
async function open(transport: 'sse' | 'ws', listener?: (value: number) => Promise<void> | void) {
  const serverChannel = new ServerChannel()
  getChannelMux().registerChannel(serverChannel)
  const received: number[] = []
  serverChannel.listenBinary((data: Uint8Array) => {
    const value = new DataView(data.buffer, data.byteOffset).getUint32(0)
    received.push(value)
    return listener?.(value)
  })
  const channel = new ClientChannel({
    channelId: serverChannel.id,
    connection: {
      telefuncUrl: `http://127.0.0.1:${port}/_telefunc`,
      transports: [transport],
      connectionKey: crypto.randomUUID(),
    },
  })
  await channel.opened
  posts.sizes = []
  return { channel, received }
}

function valueOf(value: number, bytes: number): Uint8Array {
  const data = new Uint8Array(bytes)
  new DataView(data.buffer).setUint32(0, value)
  return data
}

test('a healthy batched page sends 400 lossy values of 4 KiB in order, in POSTs that grow past 64 KiB', async () => {
  const { channel, received } = await open('sse')
  for (let value = 0; value < 400; value++) void channel.sendBinary(valueOf(value, 4096), { lossy: true })
  await vi.waitFor(() => expect(received.at(-1)).toBe(399), { timeout: 10_000 })
  expect(received).toEqual(Array.from({ length: 400 }, (_, value) => value))
  // Each POST asks behind its last value, so the next one isn't held back by what the window still counts in flight.
  expect(posts.sizes.length).toBeLessThanOrEqual(10)
  expect(Math.max(...posts.sizes)).toBeGreaterThan(64 * 1024)
  channel.abort()
})

test('a batched page sends lossy values past 64 KiB in POSTs that grow past one value', async () => {
  const { channel, received } = await open('sse')
  for (let value = 0; value < 80; value++) {
    void channel.sendBinary(valueOf(value, 80 * 1024), { lossy: true })
    await new Promise((resolve) => setTimeout(resolve, 15))
  }
  await vi.waitFor(() => expect(received.at(-1)).toBe(79), { timeout: 10_000 })
  expect(received).toEqual(Array.from({ length: 80 }, (_, value) => value))
  expect(posts.sizes.length).toBeLessThanOrEqual(10)
  channel.abort()
})

test('a lossy send after a POST refused as too large and retried goes on', { timeout: 15_000 }, async () => {
  posts.tooLargePast = 28 * 1024
  try {
    const { channel, received } = await open('sse')
    for (let value = 1; value <= 6; value++) void channel.sendBinary(valueOf(value, 12_000), { lossy: true })
    await vi.waitFor(() => expect(received.at(-1)).toBe(6), { timeout: 8_000 })
    void channel.sendBinary(valueOf(7, 12_000), { lossy: true })
    await vi.waitFor(() => expect(received.at(-1)).toBe(7), { timeout: 2_000 })
    channel.abort()
  } finally {
    posts.tooLargePast = Number.POSITIVE_INFINITY
  }
})

test('a page behind a 413 limit on its POSTs keeps only its newest lossy value', { timeout: 15_000 }, async () => {
  posts.tooLargePast = 28 * 1024
  try {
    const { channel, received } = await open('sse')
    for (let value = 0; value < 120; value++) {
      void channel.sendBinary(valueOf(value, 8 * 1024), { lossy: true })
      await new Promise((resolve) => setTimeout(resolve, 10))
    }
    // Past the 3 s the first refusal asks for, two values fit a POST, one of which goes every 300 ms.
    await vi.waitFor(() => expect(received.at(-1)).toBe(119), { timeout: 6_000 })
    expect(received.length).toBeLessThan(40)
    channel.abort()
  } finally {
    posts.tooLargePast = Number.POSITIVE_INFINITY
  }
})

test('a batched page sends no empty POST when the lossy value it saw ready gave its place to one the window refuses', async () => {
  const { channel, received } = await open('sse')
  const answered = vi.spyOn(RoundTrips.prototype, 'postAnswered')
  // Each time the outbox empties, a value seems ready, though none the window admits is in the mailbox.
  vi.spyOn(LossyCarrier.prototype, 'hasReady').mockReturnValue(true)
  void channel.sendBinary(valueOf(1, 64))
  await vi.waitFor(() => expect(received).toEqual([1]))
  await new Promise((resolve) => setTimeout(resolve, 1000))
  // An empty POST would have no oldest frame to time.
  expect(answered.mock.calls.filter(([wait]) => !Number.isFinite(wait))).toEqual([])
  channel.abort()
})

test("a lossy page broadcast's publishes before its wire opens share one acknowledgement", async () => {
  const key = crypto.randomUUID()
  const serverBroadcast = new ServerBroadcast({ key })
  getChannelMux().registerChannel(serverBroadcast)
  const received: number[] = []
  const subscriber = new ServerBroadcast({ key })
  subscriber.subscribeBinary((data) => void received.push(new DataView(data.buffer, data.byteOffset).getUint32(0)))
  const broadcast = new ClientBroadcast({
    channelId: serverBroadcast.id,
    key,
    lossy: true,
    connection: {
      telefuncUrl: `http://127.0.0.1:${port}/_telefunc`,
      transports: ['sse'],
      connectionKey: crypto.randomUUID(),
    },
  })
  const acks = Array.from({ length: 1000 }, (_, value) => broadcast.publishBinary(valueOf(value, 8)))
  expect(broadcast['supersededAcks']).toEqual([])
  const [first, last] = [await acks[0], await acks[999]]
  expect(first).toEqual(last)
  expect(received).toEqual([999])
  broadcast.abort()
})

for (const transport of ['sse', 'ws'] as const) {
  test(`over ${transport}, a page out of credit for its server keeps only its newest lossy value`, async () => {
    let release = () => {}
    const held = new Promise<void>((resolve) => (release = resolve))
    const { channel, received } = await open(transport, (value) => (value === 1 ? held : undefined))
    void channel.sendBinary(valueOf(1, 10 * 1024 * 1024), { lossy: true })
    await vi.waitFor(() => expect(received).toEqual([1]), { timeout: 5_000 })
    for (let value = 2; value <= 11; value++) void channel.sendBinary(valueOf(value, 64), { lossy: true })
    await new Promise((resolve) => setTimeout(resolve, 300))
    release()
    await vi.waitFor(() => expect(received.at(-1)).toBe(11), { timeout: 5_000 })
    await new Promise((resolve) => setTimeout(resolve, 200))
    expect(received).toEqual([1, 11])
    channel.abort()
  })
}

afterEach(() => {
  vi.useRealTimers()
  vi.restoreAllMocks()
})

/** A carrier on a WebSocket's path, or with `asksAhead` false, on a path in order. A value goes to the socket as it is
 *  granted, or past `pieceBytes`, its first piece does and its rest waits in its lane. An ask goes as `PieceSender.ask`
 *  sends it: behind a rest its lane holds, otherwise at once. `asks` records each handed. */
function link({ pieceBytes = Number.POSITIVE_INFINITY, ackGapMs = WIRE_PIECES_ACK_GAP_MS, asksAhead = true } = {}) {
  vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout', 'performance'] })
  const start = performance.now()
  const at = (ms: number) => vi.advanceTimersByTime(start + ms - performance.now())
  const asks: ('ahead' | 'behind')[] = []
  let rest: { lane: number; bytes: number; asked: boolean } | null = null
  const handAsk = (kind: 'ahead' | 'behind') => {
    asks.push(kind)
    carrier.askHanded(performance.now())
  }
  const path = {
    transmittedBytes: 0,
    reservedBytes: 0,
    confirmedBytes: 0,
    /** The largest value the path's next send takes. */
    room: Number.POSITIVE_INFINITY,
    ackGapMs: () => ackGapMs,
    ask(lane: number | null) {
      if (lane !== null && rest?.lane === lane) rest.asked = true
      else handAsk(asksAhead ? 'ahead' : 'behind')
    },
    asksAhead,
    fitsNext: (bytes: number) => bytes <= path.room,
    roomWanted() {},
    idlesBetweenBatches: () => false,
  }
  const carrier = new LossyCarrier(path)
  /** A receipt arrives: its receiver, 5 ms away on the sender's clock, took `took` bytes, all handed unless given, the
   *  newest ask it answers having reached it at `askedAt`. */
  const receipt = (askedAt: number, took = path.transmittedBytes) => {
    const sentAt = performance.now() - 5
    return carrier.receipt({ took, tookAtMs: sentAt, askAtMs: start + askedAt, sentAtMs: sentAt }, performance.now())
  }
  const stream = (lane: number) => {
    const granted: number[] = []
    const host = { blocked: false }
    const lossy = new LossyStream<number>({
      carrier,
      lane,
      host: {
        hand(bytes) {
          granted.push(bytes)
          const first = Math.min(bytes, pieceBytes)
          path.transmittedBytes += first
          if (first === bytes) return
          rest = { lane, bytes: bytes - first, asked: false }
          path.reservedBytes += rest.bytes
        },
        hold() {},
        letGo() {},
        bytes: (bytes) => bytes,
        outOfCredit: () => false,
        waitsOnWire: () => host.blocked,
      },
    })
    return { lossy, granted, host }
  }
  /** The rest of the frame in pieces goes, and the ask behind it. */
  const restGoes = () => {
    if (rest === null) return
    path.transmittedBytes += rest.bytes
    path.reservedBytes -= rest.bytes
    if (rest.asked) handAsk('behind')
    rest = null
  }
  return { at, asks, carrier, path, receipt, restGoes, stream }
}

/** `link`, at 100 B/ms with a round trip of 10 ms, as two receipts measured them. */
function measuredLink(options: { pieceBytes?: number } = {}) {
  const measured = link(options)
  const { at, asks, receipt, stream } = measured
  const seeding = stream(0)
  // The ask behind the first 1,000 B measures the round trip; the 10,000 B after it, the receiver's rate over 100 ms.
  seeding.lossy.send(1000)
  at(1)
  seeding.lossy.send(6000)
  at(10)
  receipt(5, 1000)
  at(11)
  seeding.lossy.send(4000)
  at(110)
  receipt(55)
  asks.length = 0
  return measured
}

test('a stream that fell behind is granted its newest value only once the window and its path take it', () => {
  const { at, path, receipt, stream } = measuredLink()
  stream(0).lossy.send(5000)
  path.room = 4000
  const behind = stream(1)
  behind.host.blocked = true
  at(111)
  behind.lossy.send(1000)
  at(112)
  behind.lossy.send(50_000)
  // Past a round trip and the slack, the 51,000 B it holds take longer to drain than the link allows: it skips to the
  // newest, which neither the window nor the path takes now.
  at(430)
  behind.host.blocked = false
  behind.lossy.mayGo()
  expect(behind.granted).toEqual([])
  // Nothing went past the 5,000 B in flight.
  expect(path.transmittedBytes).toBe(16_000)
  path.room = Number.POSITIVE_INFINITY
  at(440)
  receipt(115)
  expect(behind.granted).toEqual([50_000])
})

test('a refused value asks ahead of the rest of a frame in pieces, and the ask behind that rest still goes', () => {
  const { at, asks, carrier, receipt, restGoes, stream } = measuredLink({ pieceBytes: 8000 })
  stream(0).lossy.send(40_000)
  expect(asks).toEqual([])
  // The pacer holds the next value until the 40,000 B went at the link's rate.
  const next = stream(1)
  at(200)
  next.lossy.send(1000)
  expect(asks).toEqual(['ahead'])
  // One ask ahead at a time: the next refusal waits for its receipt.
  at(260)
  carrier.turn()
  expect(asks).toEqual(['ahead'])
  at(300)
  restGoes()
  expect(asks).toEqual(['ahead', 'behind'])
  at(320)
  expect(receipt(305)).toBe(true)
  at(430)
  expect(next.granted).toEqual([1000])
})

test('before its first round trip, values to a receiver that batches its receipts go at once under one ask, whose receipt measures the round trip and the rate', () => {
  const { at, asks, receipt, stream } = link({ ackGapMs: 200, asksAhead: false })
  const values = stream(0)
  // 1,000 B every 60 ms, past the ask throttle: the first value's ask stays the only one.
  for (const ms of [0, 60, 120, 180]) {
    at(ms)
    values.lossy.send(1000)
  }
  expect(values.granted).toEqual([1000, 1000, 1000, 1000])
  // A value past the 64 KiB window waits, and asks no more.
  at(190)
  values.lossy.send(62_000)
  expect(asks).toEqual(['behind'])
  // Its receipt, written once the receiver took all 4,000 B: a round trip of 10 ms, and 3,000 B in the 190 ms after the
  // ask arrived. The 62,000 B go alone, at that rate, so the next value waits for them.
  at(200)
  receipt(5)
  at(300)
  values.lossy.send(1000)
  expect(values.granted).toEqual([1000, 1000, 1000, 1000, 62_000])
})

test('on a path in order, a lossy value goes at once beside a busy sibling channel, and asks no more than covers what was handed', () => {
  const { at, asks, path, receipt, stream } = link({ ackGapMs: 200, asksAhead: false })
  // A sibling channel's 20,000 B are in flight as the first value comes: one ask goes behind them, the value beside them.
  path.transmittedBytes = 20_000
  const values = stream(0)
  values.lossy.send(1000)
  expect(asks).toEqual(['behind'])
  expect(values.granted).toEqual([1000])
  // The receipt for the sibling's bytes measures the round trip; the next value asks behind all that was handed.
  at(60)
  receipt(55, 20_000)
  values.lossy.send(1000)
  expect(asks).toEqual(['behind', 'behind'])
  // A value the window refuses asks no more: the outstanding ask covers every byte handed.
  values.lossy.send(70_000)
  at(200)
  expect(asks).toEqual(['behind', 'behind'])
  expect(values.granted).toEqual([1000, 1000])
})

test('values at 60 a second over a 900 ms round trip go on without a pause past the round trip window', () => {
  const { at, carrier, path, stream } = link()
  // The receiver, 450 ms away each way, takes all it is sent and answers each ask as it arrives.
  const arriving: { end: number; at: number }[] = []
  const ask = path.ask
  path.ask = (lane) => {
    arriving.push({ end: path.transmittedBytes, at: performance.now() + 450 })
    ask(lane)
  }
  const values = stream(0)
  const grantedAt: number[] = []
  for (let ms = 0; ms <= 19_000; ms++) {
    at(ms)
    for (let next = arriving[0]; next !== undefined && next.at + 450 <= ms; next = arriving[0]) {
      arriving.shift()
      const writtenAt = ms32(next.at)
      carrier.receipt({ took: next.end, tookAtMs: writtenAt, askAtMs: writtenAt, sentAtMs: writtenAt }, ms)
    }
    if (ms % 50 === 0 || ms % 50 === 17 || ms % 50 === 33) values.lossy.send(1024)
    while (grantedAt.length < values.granted.length) grantedAt.push(ms)
  }
  // Each value goes as it is sent, 16 or 17 ms after the last.
  const gaps = grantedAt.filter((ms) => ms >= 2000).map((ms, ix, from) => (ix === 0 ? 0 : ms - from[ix - 1]!))
  expect(Math.max(...gaps)).toBe(17)
})

test('a link whose receipts show a standing queue for half the round trip window drains it under a gain below 1', () => {
  const clock = new LinkClock(() => WIRE_PIECES_ACK_GAP_MS)
  // An ask every 500 ms, 5,000 B after the last: 10 B/ms. It crosses in 200 ms each way, the first and the last with
  // no queue, the rest behind 100 ms of one.
  const caps: number[] = []
  for (let step = 0; step <= 12; step++) {
    const handedAt = 500 * step
    const took = 5000 * (step + 1)
    const askAt = handedAt + 200 + (step === 0 || step === 12 ? 0 : 100)
    clock.asked(took, handedAt)
    clock.receipt({ took, tookAtMs: handedAt + 300, askAtMs: askAt, sentAtMs: handedAt + 300 }, took, handedAt + 500)
    caps.push(clock.cap(handedAt + 500))
  }
  // 10 B/ms times 1.25 of the 400 ms round trip and the 50 ms ack gap, until 5 s pass with a queue; then 0.75 of it.
  expect(caps[9]).toBe(5500)
  expect(caps[11]).toBe(3500)
  // A receipt with no queue: the gain is back, and the link shows room for the gain on the ack gap too.
  expect(caps[12]).toBe(5625)
})

/** A clock that measured 100 asks, 10 ms apart, each handed at the next of `fractions` into its millisecond, crossing
 *  in `crossMs` each way to a receiver that writes whole milliseconds. */
function subMillisecondLink(crossMs: number, fractions: number[]) {
  const clock = new LinkClock(() => WIRE_PIECES_ACK_GAP_MS)
  for (let step = 0; step < 100; step++) {
    const handedAt = 1000 + 10 * step + fractions[step % fractions.length]!
    const took = 1000 * (step + 1)
    clock.asked(took, handedAt)
    const at = ms32(handedAt + crossMs)
    clock.receipt({ took, tookAtMs: at, askAtMs: at, sentAtMs: at }, took, handedAt + 2 * crossMs)
  }
  return clock
}

test('a link under a millisecond, whose receiver writes whole milliseconds, measures a round trip and no queue', () => {
  // Handed late in a millisecond, an ask reaches a receiver whose clock still reads its start: it seems to arrive early.
  const early = subMillisecondLink(0.05, [0, 0.9])
  expect(early.baseRtt).toBeGreaterThanOrEqual(1)
  expect(early.cap(2000)).toBeGreaterThan(early.paceRate(2000) * WIRE_PIECES_ACK_GAP_MS)
  // The receiver's rounding stretches the round trips after the least by a fraction of a millisecond.
  const blurred = subMillisecondLink(0.6, [0.4, 0.9, ...Array<number>(98).fill(0.4)])
  expect(blurred.overloaded).toBe(false)
})
