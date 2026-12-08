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
    const opened = (await openWire(opening(connId))).getReader()
    expect((await opened.read()).done).toBe(false)
    for (const body of [
      encodeSseRequest({ connId, close: true }),
      // A batch for the wire the close just ended.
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

/** Whether a message of the server's carries a RECONCILED. */
function hasReconciled(message: Uint8Array<ArrayBuffer>): boolean {
  return (isOneFrame(message) ? [message] : messageFrames(message)).some((frame) => frame[0] === TAG.RECONCILED)
}

/** Reads the event stream up to the server's RECONCILED. */
async function readUntilReconciled(events: ReadableStreamDefaultReader<Uint8Array>) {
  const decoder = new SseEvents()
  let reconciled = false
  while (!reconciled) {
    const { value } = await events.read()
    assert(value)
    decoder.push(value as Uint8Array<ArrayBuffer>, (event) => void (reconciled ||= hasReconciled(event)))
  }
}

test('a page that leaves as its upgrade moved its session to a WebSocket, its event stream cut first, ends its channels', async () => {
  const mux = getChannelMux()
  let committed = 0
  const websocket: ServerTransport<object> = {
    getConnId: () => null,
    sendNow: (_probe, message) => void (hasReconciled(message) && committed++),
    type: CHANNEL_TRANSPORT.WS,
    wholeMessages: true,
    bufferedAmount: () => 0,
    close() {},
  }
  const ends: (Error | null)[] = []
  for (const probeClosedFirst of [true, false]) {
    const channel = new ServerChannel()
    mux.registerChannel(channel)
    const connId = crypto.randomUUID()
    const sessionId = crypto.randomUUID()
    const open = [{ id: channel.id, ix: 0, lastSeq: 0 }]
    const opening = encodeSseRequest({ connId, streamResponse: true }, [
      encode.reconcile({ sessionId, attempt: 1, open: [{ ...open[0]!, initial: true }] }),
    ])
    const events = (await openWire(opening)).getReader()
    await readUntilReconciled(events)
    // The page's probe, numbered after its event stream's wire, takes the session with the barrier.
    const probe = {}
    mux.onWireOpen(probe, websocket)
    await mux.onWireMessage(probe, encode.prepare({ sessionId, attempt: 2, upgradeId: connId }))
    const barrier = encode.barrier({ sessionId, upgradeId: connId, open })
    expect((await post(encodeSseRequest({ connId }, [barrier]))).statusCode).toBe(200)

    // The browser cuts the event stream, then the probe, before the page's `pagehide`: the probe's close may reach the
    // server after the page's close POST.
    await events.cancel()
    if (probeClosedFirst) mux.onWireClosed(probe, 'transient')
    await post(encodeSseRequest({ connId, close: true, hold: { sessionId, attempt: 2 } }))
    ends.push(channel.isClosed ? await channel.closed : null)
  }
  expect(committed).toBe(2)
  expect(ends).toEqual([new ChannelPageLeftError(), new ChannelPageLeftError()])
})

test('a close POST that detaches a live WebSocket holder stops its pending registration waits before a late channel registers', async () => {
  const mux = getChannelMux()
  const websocket: ServerTransport<object> = {
    getConnId: () => null,
    sendNow() {},
    type: CHANNEL_TRANSPORT.WS,
    wholeMessages: true,
    bufferedAmount: () => 0,
    close() {},
  }
  const channel = new ServerChannel()
  const pending = new ServerChannel()
  mux.registerChannel(channel)
  const connId = crypto.randomUUID()
  const sessionId = crypto.randomUUID()
  const open = [
    { id: channel.id, ix: 0, lastSeq: 0 },
    { id: pending.id, ix: 1, lastSeq: 0 },
  ]
  const opening = encodeSseRequest({ connId, streamResponse: true }, [
    encode.reconcile({ sessionId, attempt: 1, open: open.map((entry) => ({ ...entry, initial: true })) }),
  ])
  const events = (await openWire(opening)).getReader()
  await readUntilReconciled(events)
  const probe = {}
  mux.onWireOpen(probe, websocket)
  await mux.onWireMessage(probe, encode.prepare({ sessionId, attempt: 2, upgradeId: connId }))
  expect(
    (await post(encodeSseRequest({ connId }, [encode.barrier({ sessionId, upgradeId: connId, open })]))).statusCode,
  ).toBe(200)
  await events.cancel()
  await post(encodeSseRequest({ connId, close: true, hold: { sessionId, attempt: 2 } }))
  expect(await channel.closed).toEqual(new ChannelPageLeftError())
  expect(() => mux.registerChannel(pending)).not.toThrow()
  mux.onWireClosed(probe, 'transient')
})
