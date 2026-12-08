import { PassThrough } from 'node:stream'
import { expect, test, vi } from 'vitest'

import { assert } from '../../../utils/assert.js'
import { CHANNEL_TRANSPORT, WIRE_VERSION } from '../../constants.js'
import { encodeSseRequest, encodeSseRequestMetadata, encodeU32 } from '../../wire/envelope.js'
import { encode, isOneFrame, messageFrames } from '../../wire/frame.js'
import { SseEvents } from '../../wire/SseEvents.js'
import { TAG } from '../../wire/tags.js'
import { config } from '../../../node/server/serverConfig.js'
import type { ReconcileOpenEntry } from '../../wire/payloads.js'
import { handleSseChannelRequest } from './sse.js'
import { getChannelMux, type ServerTransport } from './ChannelMux.js'
import { ServerChannel } from './ServerChannel.js'
import { ChannelPageLeftError } from '../channelErrors.js'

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

function opening(connId: string, open: ReconcileOpenEntry[] = []) {
  return encodeSseRequest({ connId, streamResponse: true }, [
    encode.reconcile({ sessionId: crypto.randomUUID(), attempt: 1, open }),
  ])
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
  const ping = encode.ping([])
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
  expect((await post(encodeSseRequest({ connId }, [encode.ping([])]))).statusCode).toBe(200)
})

test("a page whose open's RECONCILE crosses for longer than the ping deadline, its bytes arriving all along, gets its RECONCILED before its wire ends", async () => {
  vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout', 'performance'] })
  try {
    const connId = crypto.randomUUID()
    // 64 channels' entries, 512 bytes every 500 ms: about 4.5 s, past the deadline of 2.5 s.
    const open = Array.from({ length: 64 }, (_, ix) => ({ id: crypto.randomUUID(), ix, lastSeq: 0 }))
    const bytes = new Uint8Array(await opening(connId, open).arrayBuffer())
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
  expect((await post(encodeSseRequest({ connId }, [encode.ping([])]))).statusCode).toBe(200)
  await opened.cancel()
})

test('a request that opens no stream lets go of its body once answered', async () => {
  const answers: object[] = []
  for (const viaNode of [false, true]) {
    const connId = crypto.randomUUID()
    const sessionId = crypto.randomUUID()
    const opened = (await openWire(openSession(sessionId, 1, undefined, connId))).getReader()
    expect(await readUntilReconciled(opened)).toBe(true)
    for (const body of [
      encodeSseRequest({ leave: { sessionId, attempt: 1 } }),
      // A batch for the wire the leave just ended.
      encodeSseRequest({ connId }, [encode.ping([])]),
      new Blob([encodeU32(2), '{}']),
    ]) {
      const bytes = new Uint8Array(await body.arrayBuffer())
      if (viaNode) {
        const node = new PassThrough()
        node.write(bytes)
        const { statusCode } = await handleSseChannelRequest(postRequest(), node)
        answers.push({ statusCode, readable: node.listenerCount('readable'), end: node.listenerCount('end') })
      } else {
        const web = postRequest(bytes)
        const { statusCode } = await handleSseChannelRequest(web, undefined)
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
    { statusCode: 200, ...node },
    { statusCode: 400, ...node },
    { statusCode: 400, ...node },
  ])
})

/** A page's session, opened on an SSE wire by its attempt `attempt`, with `channel` where one is given. */
function openSession(sessionId: string, attempt: number, channel?: ServerChannel, connId = crypto.randomUUID()) {
  const open: ReconcileOpenEntry[] = channel ? [{ id: channel.id, ix: 0, lastSeq: 0, initial: true }] : []
  return encodeSseRequest({ connId, streamResponse: true }, [encode.reconcile({ sessionId, attempt, open })])
}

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

function leave(sessionId: string, attempt: number) {
  return post(encodeSseRequest({ leave: { sessionId, attempt } }))
}

test("a page's leave closes the wire that holds its session, an event stream or a WebSocket", async () => {
  const mux = getChannelMux()
  const closes: object[] = []
  const websocket: ServerTransport<object> = {
    getConnId: () => null,
    sendNow() {},
    type: CHANNEL_TRANSPORT.WS,
    wholeMessages: true,
    bufferedAmount: () => 0,
    close: (peer) => void closes.push(peer),
  }
  const sse = new ServerChannel()
  mux.registerChannel(sse)
  const sseSession = crypto.randomUUID()
  const events = (await openWire(openSession(sseSession, 1, sse))).getReader()
  expect(await readUntilReconciled(events)).toBe(true)
  expect((await leave(sseSession, 1)).statusCode).toBe(200)
  while (!(await events.read()).done);
  expect(await sse.closed).toEqual(new ChannelPageLeftError())

  const ws = new ServerChannel()
  mux.registerChannel(ws)
  const wsSession = crypto.randomUUID()
  const peer = {}
  mux.onWireOpen(peer, websocket)
  await mux.onWireMessage(
    peer,
    encode.reconcile({ sessionId: wsSession, attempt: 1, open: [{ id: ws.id, ix: 0, lastSeq: 0, initial: true }] }),
  )
  expect((await leave(wsSession, 1)).statusCode).toBe(200)
  expect(closes).toEqual([peer])
  expect(await ws.closed).toEqual(new ChannelPageLeftError())
})

test("a page's leave after its wire was lost ends the channels that wait for its reconnect", async () => {
  const channel = new ServerChannel()
  getChannelMux().registerChannel(channel)
  const sessionId = crypto.randomUUID()
  const events = (await openWire(openSession(sessionId, 1, channel))).getReader()
  expect(await readUntilReconciled(events)).toBe(true)
  await events.cancel()
  expect(channel.isClosed).toBe(false)
  await leave(sessionId, 1)
  expect(await channel.closed).toEqual(new ChannelPageLeftError())
})

test("a page's attempt that reaches the server after its leave takes nothing, with channels or none", async () => {
  const reconciled: boolean[] = []
  for (const withChannel of [true, false]) {
    const channel = withChannel ? new ServerChannel() : undefined
    if (channel) getChannelMux().registerChannel(channel)
    const sessionId = crypto.randomUUID()
    const events = (await openWire(openSession(sessionId, 1, channel))).getReader()
    expect(await readUntilReconciled(events)).toBe(true)
    // The page's second attempt was under way as it left: the server reads it after the leave.
    await events.cancel()
    await leave(sessionId, 2)
    reconciled.push(await readUntilReconciled((await openWire(openSession(sessionId, 2))).getReader()))
  }
  expect(reconciled).toEqual([false, false])
})

test('a leave for a session the server has no record of keeps nothing', async () => {
  const sessionId = crypto.randomUUID()
  expect((await leave(sessionId, 5)).statusCode).toBe(200)
  const events = (await openWire(openSession(sessionId, 1))).getReader()
  expect(await readUntilReconciled(events)).toBe(true)
  await events.cancel()
})

test('a leave that names no session and attempt of a page is refused', async () => {
  const sessionId = crypto.randomUUID()
  const statuses: number[] = []
  for (const leave of [
    'left',
    { sessionId },
    { sessionId, attempt: -1 },
    { sessionId, attempt: 1.5 },
    { sessionId, attempt: 2 ** 32 },
    { sessionId: '', attempt: 1 },
    { sessionId: 'x'.repeat(129), attempt: 1 },
  ]) {
    const metadata = new TextEncoder().encode(JSON.stringify({ leave }))
    statuses.push((await post(new Blob([encodeU32(metadata.byteLength), metadata]))).statusCode)
  }
  expect(statuses).toEqual([400, 400, 400, 400, 400, 400, 400])
})
