import { PassThrough, Readable } from 'node:stream'
import { expect, test, vi } from 'vitest'

import { assert } from '../../../utils/assert.js'
import { loadStreamNodeModuleOnce } from '../../../utils/loadStreamNodeModule.js'
import { CHANNEL_TRANSPORT, WIRE_VERSION } from '../../constants.js'
import { encodeRequestEnvelope, encodeSseRequest, encodeSseRequestMetadata, encodeU32 } from '../../wire/envelope.js'
import { encode, decode, isOneFrame, messageFrames } from '../../wire/frame.js'
import { SseEvents } from '../../wire/SseEvents.js'
import { TAG } from '../../wire/tags.js'
import { config } from '../../../node/server/serverConfig.js'
import { LEAVE_MAX_BYTES, type ReconcileOpenEntry } from '../../wire/payloads.js'
import { handleSseChannelRequest } from './sse.js'
import { handleChannelLeaveRequest } from './leave.js'
import { ChannelMux, getChannelMux } from './ChannelMux.js'
import { ChannelPageLeftError } from '../channelErrors.js'
import { ServerChannel } from './ServerChannel.js'
import { ClientChannel } from '../client/ClientChannel.js'
import { Session } from '../client/Session.js'

// A ping deadline of 2.5 s: two intervals, after the half interval the page may hold its PING for a POST.
config.channel = { pingInterval: 1000 }

function postRequest(body?: BodyInit) {
  const url = `http://test.local/_telefunc?wire=${WIRE_VERSION}`
  // Node's Request takes `duplex`, which the DOM's RequestInit doesn't name.
  const init = { method: 'POST', body, duplex: 'half' }
  return new Request(url, init)
}

function post(body: BodyInit) {
  return handleSseChannelRequest(postRequest(body), undefined)
}

function opening(
  connId: string,
  {
    open = [],
    sessionId = crypto.randomUUID(),
    attempt = 1,
  }: { open?: ReconcileOpenEntry[]; sessionId?: string; attempt?: number } = {},
) {
  return encodeSseRequest({ connId, streamResponse: true }, [encode.reconcile({ sessionId, attempt, open })])
}

/** The event stream an open POST was answered with. */
async function openWire(body: BodyInit) {
  const { statusCode, body: events } = await post(body)
  expect(statusCode).toBe(200)
  assert(events instanceof ReadableStream)
  return events
}

test('a page whose upload POST is read only after server code held the event loop past the ping deadline keeps its wire', async () => {
  const connId = crypto.randomUUID()
  const opened = await openWire(opening(connId))
  // Its RECONCILED: the server ran the open's RECONCILE, which starts the deadline.
  expect((await opened.getReader().read()).done).toBe(false)

  // Server code holds the event loop 1 s past the deadline, as a synchronous loop of sends does: the deadline's timer
  // runs 1 s late, which leaves the read of the upload below room on a loaded machine.
  const until = performance.now() + 3_000
  while (performance.now() < until);

  // The page sent its upload POST meanwhile; the server reads it some turns after letting go of the event loop. Its
  // 200 ms are armed in the first timers phase after the hold, which reads the clock again: a timer armed during the
  // hold counts from the loop's time read before it, so it would already be due.
  const ping = encode.ping()
  const upload = post(
    new ReadableStream<Uint8Array>({
      start: (controller) => {
        setTimeout(() =>
          setTimeout(() => {
            controller.enqueue(encodeSseRequestMetadata({ connId, streamRequest: true }))
            controller.enqueue(encodeU32(ping.byteLength))
            controller.enqueue(ping)
            controller.close()
          }, 200),
        )
      },
    }),
  )

  expect((await upload).statusCode).toBe(200)
})

test('a page that held its PING for a POST, then stalled for most of an interval, keeps its wire', async () => {
  const connId = crypto.randomUUID()
  const opened = await openWire(opening(connId))
  // Its RECONCILED: the server ran the open's RECONCILE, which starts the deadline.
  expect((await opened.getReader().read()).done).toBe(false)

  // Its PING goes an interval on, held half an interval for a POST, and the page stalls 0.8 interval more.
  await new Promise((resolve) => setTimeout(resolve, 2_300))
  expect((await post(encodeSseRequest({ connId }, [encode.ping()]))).statusCode).toBe(200)
})

test("a page whose open's RECONCILE crosses for longer than the ping deadline, its bytes arriving all along, gets its RECONCILED before its wire ends", async () => {
  vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout', 'performance'] })
  try {
    const connId = crypto.randomUUID()
    // 64 channels' entries, 512 bytes every 500 ms: about 4.5 s, past the deadline of 2.5 s.
    const open = Array.from({ length: 64 }, (_, ix) => ({ id: crypto.randomUUID(), ix, lastSeq: 0 }))
    const bytes = new Uint8Array(await opening(connId, { open }).arrayBuffer())
    let sent = 0
    const body = new ReadableStream<Uint8Array>(
      {
        pull: (controller) =>
          new Promise<void>((resolve) => {
            if (sent >= bytes.byteLength) {
              controller.close()
              return resolve()
            }
            setTimeout(() => {
              controller.enqueue(bytes.slice(sent, sent + 512))
              sent += 512
              resolve()
            }, 500)
          }),
      },
      { highWaterMark: 0 },
    )
    const answering = openWire(body)
    let answered = false
    void answering.then(() => void (answered = true))
    while (!answered) await vi.advanceTimersByTimeAsync(100)
    const events = (await answering).getReader()
    const decoder = new SseEvents()
    // What the page reads first of the two: the RECONCILED, or the stream's end.
    const order: string[] = []
    void (async () => {
      while (order.length === 0) {
        const { done, value } = await events.read()
        if (done) return void order.push('ended')
        decoder.push(value, (event) => {
          for (const frame of isOneFrame(event) ? [event] : messageFrames(event)) {
            if (frame[0] === TAG.RECONCILED) order.push('RECONCILED')
          }
        })
      }
    })()
    while (order.length === 0) await vi.advanceTimersByTimeAsync(100)
    expect(order).toEqual(['RECONCILED'])
    await events.cancel()
  } finally {
    vi.useRealTimers()
  }
})

test('a page that stays silent past the ping deadline loses its wire', async () => {
  const connId = crypto.randomUUID()
  const openedAt = performance.now()
  const events = (await openWire(opening(connId))).getReader()
  while (!(await events.read()).done);
  expect(performance.now() - openedAt).toBeGreaterThanOrEqual(2_000)
})

/** A page on SSE alone, its channel registered on the server, whose upload the network takes up to 512 KiB ahead and
 *  the request reads 4 KiB at a time: at once while `link.up` is `'fast'`, at about 80 kB/s once `'crawling'`, but for
 *  1.75 s at its read numbered `link.pausedRead`, not at all once `'stopped'`. The event stream of the open numbered
 *  `link.withheld` delivers nothing more from then on. */
function pageOnSlowingLink() {
  const channel = new ServerChannel()
  const delivered: number[][] = []
  channel.listenBinary((bytes) => {
    delivered.push([bytes.length, bytes[0]!, bytes.at(-1)!])
    return 'ok'
  })
  getChannelMux().registerChannel(channel)
  const link = { up: 'fast' as 'fast' | 'crawling' | 'stopped', opens: 0, withheld: 0, crawled: 0, pausedRead: 0 }
  const fetchImpl = async (url: string | URL | Request, init: RequestInit = {}) => {
    const open = new Headers(init.headers).get('accept') === 'text/event-stream' ? ++link.opens : 0
    let body = init.body
    if (body instanceof ReadableStream) {
      const network = new TransformStream(undefined, new ByteLengthQueuingStrategy({ highWaterMark: 512 * 1024 }))
      const reader = body.pipeThrough(network).getReader()
      let chunk = new Uint8Array(0)
      body = new ReadableStream<Uint8Array>(
        {
          async pull(controller) {
            if (chunk.length === 0) {
              const { done, value } = await reader.read()
              if (done) return controller.close()
              chunk = value
            }
            if (link.up === 'stopped') await new Promise(() => {})
            if (link.up === 'crawling' && chunk.length > 1024) {
              const delay = ++link.crawled === link.pausedRead ? 1_750 : 50
              await new Promise((resolve) => setTimeout(resolve, delay))
            }
            controller.enqueue(chunk.slice(0, 4096))
            chunk = chunk.subarray(4096)
          },
          cancel: (reason) => reader.cancel(reason),
        },
        { highWaterMark: 0 },
      )
    }
    const answer = await handleSseChannelRequest(
      new Request(url, { ...init, body, duplex: 'half' } as RequestInit),
      undefined,
    )
    assert(!(answer.body instanceof Readable))
    let events = answer.body
    if (open > 0 && events instanceof ReadableStream) {
      events = events.pipeThrough(
        new TransformStream({
          transform: (chunk, controller) => {
            if (link.withheld !== open) controller.enqueue(chunk)
          },
        }),
      )
    }
    const headers: [string, string][] = [['Content-Type', answer.contentType], ...answer.headers]
    return new Response(events, { status: answer.statusCode, headers })
  }
  const page = new ClientChannel({
    channelId: channel.id,
    connection: {
      transports: [CHANNEL_TRANSPORT.SSE],
      fetchImpl,
      session: new Session({ url: 'http://test.local/_telefunc', perCall: false }),
      connectionKey: crypto.randomUUID(),
      idleTimeout: 0,
    },
  })
  return { channel, page, delivered, link }
}

test.each([
  { upload: 'a large frame', sent: [[256 * 1024, 42, 42]], updates: false },
  { upload: 'a large frame, pausing for 1.75 s,', sent: [[256 * 1024, 42, 42]], updates: false, pausedRead: 23 },
  {
    upload: 'a burst of frames',
    sent: Array.from({ length: 12 }, (_, i) => [32 * 1024, 10 + i, 10 + i]),
    updates: false,
  },
  { upload: 'a large frame, as the server sends updates', sent: [[256 * 1024, 10, 10]], updates: true },
])(
  'a page whose streaming upload slows to a crawl as it sends $upload keeps its wire',
  async ({ sent, updates, pausedRead = 0 }) => {
    const { channel, page, delivered, link } = pageOnSlowingLink()
    link.pausedRead = pausedRead
    const received: number[] = []
    page.listenBinary((bytes) => void received.push(bytes.length))
    const pings = vi.spyOn(ChannelMux.prototype as unknown as { handlePing(): void }, 'handlePing')
    const pongs = vi.spyOn(encode, 'pong')
    try {
      await page.opened
      // A fast transfer sizes the upload's frames, and what the page sends ahead, for the fast link.
      expect(await page.sendBinary(new Uint8Array(512 * 1024).fill(7), { ack: true })).toBe('ok')
      link.up = 'crawling'
      // Each frame takes long to cross, and the page's PINGs wait behind them.
      const frames = sent.map(([length, fill]) => new Uint8Array(length!).fill(fill!))
      for (const frame of frames.slice(0, -1)) void page.sendBinary(frame)
      const acked = page.sendBinary(frames.at(-1)!, { ack: true })
      if (updates) {
        // The server's updates fill the page's window, as the page's receipt for them waits behind the upload.
        await channel.sendBinary(new Uint8Array(128 * 1024))
        for (let i = 0; i < 15; i++) {
          await new Promise((resolve) => setTimeout(resolve, 200))
          await channel.sendBinary(new Uint8Array(8 * 1024))
        }
      }
      expect(await acked).toBe('ok')
      expect(link.opens).toBe(1)
      expect(delivered).toEqual([[512 * 1024, 7, 7], ...sent])
      // Each PONG answers a PING the server read.
      expect(pongs.mock.calls.length).toBe(pings.mock.calls.length)
      if (updates) {
        await vi.waitFor(() => expect(received).toEqual([128 * 1024, ...Array<number>(15).fill(8 * 1024)]))
      }
    } finally {
      page.abort()
      channel.close()
      pings.mockRestore()
      pongs.mockRestore()
    }
  },
  15_000,
)

test('a page whose streaming upload crawls drops its wire by its ping deadline once it hears nothing, or the upload stops', async () => {
  const { channel, page, link } = pageOnSlowingLink()
  try {
    await page.opened
    expect(await page.sendBinary(new Uint8Array(512 * 1024).fill(7), { ack: true })).toBe('ok')
    link.up = 'crawling'
    page.sendBinary(new Uint8Array(256 * 1024).fill(1), { ack: true }).catch(() => {})
    await new Promise((resolve) => setTimeout(resolve, 300))
    // The upload still arrives, which keeps the server's side of the wire up: only the page's deadline ends it.
    link.withheld = 1
    await vi.waitFor(() => expect(link.opens).toBe(2), { timeout: 3_500, interval: 20 })
    // The upload stops in the middle of the next frame: the server answers its last bytes, then sends no more receipts,
    // and ends the wire a ping deadline after them.
    page.sendBinary(new Uint8Array(256 * 1024).fill(2), { ack: true }).catch(() => {})
    await new Promise((resolve) => setTimeout(resolve, 1_200))
    link.up = 'stopped'
    await vi.waitFor(() => expect(link.opens).toBe(3), { timeout: 5_000, interval: 20 })
  } finally {
    page.abort()
    channel.close()
  }
}, 15_000)

test('an open with the connId of an open wire is refused, lets go of its body, and leaves that wire open', async () => {
  const connId = crypto.randomUUID()
  const opened = (await openWire(opening(connId))).getReader()
  expect((await opened.read()).done).toBe(false)

  const web = postRequest(opening(connId))
  const node = new PassThrough()
  node.write(new Uint8Array(await opening(connId).arrayBuffer()))
  const listeners = () => ['readable', 'end'].map((event) => node.listenerCount(event))
  const before = listeners()
  const refused = [
    (await handleSseChannelRequest(web, undefined)).statusCode,
    (await handleSseChannelRequest(postRequest(), node)).statusCode,
  ]

  expect({ refused, webLocked: web.body?.locked, nodeListeners: listeners() }).toEqual({
    refused: [400, 400],
    webLocked: false,
    nodeListeners: before,
  })
  expect((await post(encodeSseRequest({ connId }, [encode.ping()]))).statusCode).toBe(200)
  await opened.cancel()
})

test('a request that opens no stream lets go of its body once answered', async () => {
  const answers: object[] = []
  for (const viaNode of [false, true]) {
    const connId = crypto.randomUUID()
    const sessionId = crypto.randomUUID()
    const opened = (await openWire(opening(connId, { sessionId }))).getReader()
    expect(await readUntilReconciled(opened)).toBe(true)
    for (const [handle, body] of [
      [handleChannelLeaveRequest, leaveBody(sessionId, 1)],
      [handleChannelLeaveRequest, new Blob([encodeU32(LEAVE_MAX_BYTES + 1)])],
      // A batch for the wire the leave just ended.
      [handleSseChannelRequest, encodeSseRequest({ connId }, [encode.ping()])],
      [handleSseChannelRequest, new Blob([encodeU32(2), '{}'])],
    ] as const) {
      const bytes = new Uint8Array(await body.arrayBuffer())
      if (viaNode) {
        const node = new PassThrough()
        node.write(bytes)
        const { statusCode } = await handle(postRequest(), node)
        answers.push({ statusCode, readable: node.listenerCount('readable'), end: node.listenerCount('end') })
      } else {
        const web = postRequest(bytes)
        const { statusCode } = await handle(web, undefined)
        answers.push({ statusCode, locked: web.body?.locked })
      }
    }
    await opened.cancel()
  }
  const web = { locked: false }
  const node = { readable: 0, end: 0 }
  expect(answers).toEqual([
    { statusCode: 200, ...web },
    { statusCode: 400, ...web },
    { statusCode: 400, ...web },
    { statusCode: 400, ...web },
    { statusCode: 200, ...node },
    { statusCode: 400, ...node },
    { statusCode: 400, ...node },
    { statusCode: 400, ...node },
  ])
})

/** Reads the event stream up to its RECONCILED: true once it came, false where the stream ended first. */
async function readUntilReconciled(events: ReadableStreamDefaultReader<Uint8Array>): Promise<boolean> {
  const decoder = new SseEvents()
  let reconciled = false
  while (!reconciled) {
    const { done, value } = await events.read()
    if (done) return false
    decoder.push(value as Uint8Array<ArrayBuffer>, (event) => {
      for (const frame of isOneFrame(event) ? [event] : messageFrames(event)) reconciled ||= frame[0] === TAG.RECONCILED
    })
  }
  return true
}

function leaveBody(sessionId: string, attempt: number) {
  return encodeRequestEnvelope(JSON.stringify({ sessionId, attempt }), [])
}

test("a page's attempt that reaches the server after its leave takes nothing, with channels or none", async () => {
  const reconciled: boolean[] = []
  const closeErrors: (Error | null)[] = []
  for (const withChannel of [true, false]) {
    const channel = withChannel ? new ServerChannel() : undefined
    if (channel) {
      getChannelMux().registerChannel(channel)
      channel.onClose((err) => {
        closeErrors.push(err)
      })
    }
    const sessionId = crypto.randomUUID()
    const open: ReconcileOpenEntry[] = channel ? [{ id: channel.id, ix: 0, lastSeq: 0, initial: true }] : []
    const events = (await openWire(opening(crypto.randomUUID(), { sessionId, open }))).getReader()
    expect(await readUntilReconciled(events)).toBe(true)
    // The page's second attempt was under way as it left: the server reads it after the leave.
    await events.cancel()
    await handleChannelLeaveRequest(postRequest(leaveBody(sessionId, 2)), undefined)
    const late = (await openWire(opening(crypto.randomUUID(), { sessionId, attempt: 2 }))).getReader()
    reconciled.push(await readUntilReconciled(late))
  }
  expect(reconciled).toEqual([false, false])
  expect(closeErrors).toEqual([expect.any(ChannelPageLeftError)])
})

test.each(['web', 'node'] as const)(
  'on %s SSE, held reliable frames precede lossy sends during reconciliation',
  async (kind) => {
    const channel = new ServerChannel<string, string>()
    channel.onOpen(() => {
      void channel.send('one')
      void channel.send('two')
      void channel.send('three', { lossy: true })
    })
    getChannelMux().registerChannel(channel)
    const body = opening(crypto.randomUUID(), { open: [{ id: channel.id, ix: 1, lastSeq: 0 }] })
    // Each event is one frame (`EventStream`).
    const texts: [seq: number, text: string][] = []
    const held = [
      [1, '"one"'],
      [2, '"two"'],
      [3, '"three"'],
    ]
    const decoder = new SseEvents()
    const takeEvent = (event: Uint8Array<ArrayBuffer>) => {
      const frame = decode(event)
      if (frame.tag === TAG.TEXT && frame.index === 1) texts.push([frame.seq, frame.text])
    }
    const takeChunk = (chunk: Uint8Array) => decoder.push(chunk, takeEvent)
    const readUntil = async (reader: ReadableStreamDefaultReader<Uint8Array>, count: number) => {
      while (texts.length < count) {
        const { done, value } = await reader.read()
        expect(done).toBe(false)
        if (value) takeChunk(value)
      }
    }

    try {
      if (kind === 'node') {
        await loadStreamNodeModuleOnce()
        const node = new PassThrough()
        node.end(new Uint8Array(await body.arrayBuffer()))
        const { statusCode, body: stream } = await handleSseChannelRequest(postRequest(), node)
        expect(statusCode).toBe(200)
        assert(stream && typeof stream !== 'string' && !(stream instanceof ReadableStream))
        for await (const chunk of stream) {
          takeChunk(chunk as Uint8Array)
          if (texts.length >= 3) break
        }
        expect(texts.slice(0, 3)).toEqual(held)
      } else {
        const reader = (await openWire(body)).getReader()
        try {
          await readUntil(reader, 3)
          // Burst 32 consecutive lossy values with no receipts: the SSE drain wakes them all in order.
          for (let i = 0; i < 32; i++) void channel.send(`burst-${i}`, { lossy: true })
          await readUntil(reader, 35)
        } finally {
          await reader.cancel()
        }
        const burst = Array.from({ length: 32 }, (_, i) => [i + 4, `"burst-${i}"`])
        expect(texts).toEqual([...held, ...burst])
      }
    } finally {
      channel.close()
    }
  },
)
