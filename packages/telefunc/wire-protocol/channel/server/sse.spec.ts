import { expect, test, vi } from 'vitest'

import { assert } from '../../../utils/assert.js'
import { ClientConnection } from '../client/ClientConnection.js'
import { SseTransport } from '../client/SseTransport.js'
import { fakeMuxChannel } from '../client/fakeMuxChannel.fixture.js'
import { CHANNEL_PUMP_TAG_END, CHANNEL_PUMP_TAG_PART, WIRE_VERSION } from '../../constants.js'
import { encodeSseRequest, encodeSseRequestMetadata, encodeU32 } from '../../wire/envelope.js'
import { encode, isOneFrame, messageFrames } from '../../wire/frame.js'
import { SseEvents } from '../../wire/SseEvents.js'
import { TAG } from '../../wire/tags.js'
import { createDeferred } from '../../../utils/createDeferred.js'
import { config } from '../../../node/server/serverConfig.js'
import { NetworkError } from '../../../shared/NetworkError.js'
import type { ReconcileOpenEntry } from '../../wire/payloads.js'
import { getChannelMux } from './ChannelMux.js'
import { ServerChannel } from './ServerChannel.js'
import { handleSseChannelRequest } from './sse.js'

// A ping deadline of 2.5 s: two intervals, after the half interval the page may hold its PING for a POST.
config.channel = { pingInterval: 1000 }

function post(body: BodyInit) {
  const url = `http://test.local/_telefunc?wire=${WIRE_VERSION}`
  // Node's Request takes `duplex`, which the DOM's RequestInit doesn't name.
  const init = { method: 'POST', body, duplex: 'half' }
  return handleSseChannelRequest(new Request(url, init), undefined)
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
  if (!(events instanceof ReadableStream)) throw new Error('no event stream')
  return events
}

test('a batch POST whose wire closed before its frames ran is refused', async () => {
  const connId = crypto.randomUUID()
  const opened = await openWire(opening(connId))

  // The batch's metadata arrives at once, its frame only once the handler reads for it.
  const reading = createDeferred<ReadableStreamDefaultController<Uint8Array>>()
  let reads = 0
  const body = new ReadableStream<Uint8Array>(
    {
      pull: (controller) => {
        if (++reads === 1) controller.enqueue(encodeSseRequestMetadata({ connId }))
        else reading.resolve(controller)
      },
    },
    { highWaterMark: 0 },
  )
  const answer = post(body)
  const controller = await reading.promise

  // The page's event stream is cancelled, closing the wire, while the batch's frame is on its way.
  await opened.cancel()
  const ping = encode.ping([])
  controller.enqueue(encodeU32(ping.byteLength))
  controller.enqueue(ping)
  controller.close()

  expect((await answer).statusCode).toBe(400)
})

test('a frame lost on an active SSE upload replays before a send made while reconnecting', async () => {
  const server = new ServerChannel<(value: number) => void, never>()
  const received: number[] = []
  server.listen((value) => void received.push(value))
  getChannelMux().registerChannel(server)
  const client = fakeMuxChannel({ id: server.id })
  let firstUpload = true
  const fetchImpl: typeof fetch = async (_url, init) => {
    const { body, signal } = init ?? {}
    assert(body instanceof Blob || body instanceof ReadableStream)
    if (body instanceof ReadableStream && firstUpload) {
      firstUpload = false
      const cut = new TransformStream<Uint8Array<ArrayBuffer>, Uint8Array<ArrayBuffer>>({
        transform(chunk, controller) {
          if (chunk[0] === TAG.TEXT) return controller.terminate()
          controller.enqueue(chunk)
        },
      })
      await post(body.pipeThrough(cut, { signal: signal ?? undefined }))
      throw new Error('upload connection dropped')
    }
    const result = await post(body)
    assert(typeof result.body === 'string' || result.body instanceof ReadableStream)
    return new Response(result.body, { status: result.statusCode, headers: { 'Content-Type': result.contentType } })
  }
  const connection = ClientConnection.getOrCreate('http://test.local/_telefunc', client, {
    transports: ['sse'],
    fetchImpl,
    connectionKey: server.id,
    idleTimeout: 0,
  })
  const lost = vi.spyOn(SseTransport.prototype, 'abandonActiveTransport')
  try {
    await server.opened
    connection.sendSequenced(client, 'data', encode.text, '1')
    await vi.waitFor(() => expect(lost).toHaveBeenCalledOnce())
    expect(received).toEqual([])
    connection.sendSequenced(client, 'data', encode.text, '2')
    await vi.waitFor(() => expect(received).toEqual([1, 2]), { timeout: 3000 })
  } finally {
    lost.mockRestore()
    connection.unregister(client)
    server.abort()
  }
})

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

test.each(['truncated', 'cancelled'])('an SSE batch isolates payloads with a %s stream chunk', async (ending) => {
  const channel = new ServerChannel()
  const streamChannel = new ServerChannel()
  const binary = createDeferred<Uint8Array>()
  channel.listenBinary((data) => binary.resolve(data))
  const source = streamChannel._receiveStream()
  const connId = crypto.randomUUID()
  const open = [channel, streamChannel].map((channel, ix) => {
    getChannelMux().registerChannel(channel)
    return { id: channel.id, ix, lastSeq: 0, initial: true as const }
  })
  const reply = (await openWire(opening(connId, open))).getReader()
  try {
    await reply.read()
    const data = new Uint8Array([1, 2, 3, 4, 5])
    const frames = [
      encode.text(0, JSON.stringify('a'.repeat(60_000)), 1),
      encode.binary(0, data, 2),
      encode.binary(1, new Uint8Array([CHANNEL_PUMP_TAG_PART, 1]), 1),
    ]
    if (ending === 'truncated') frames.push(encode.binary(1, new Uint8Array([CHANNEL_PUMP_TAG_END]), 2))
    // Send the whole batch as one body chunk so the binary payload is a view into the batch.
    const body = await encodeSseRequest({ connId }, frames).arrayBuffer()
    expect((await post(body)).statusCode).toBe(200)
    const received = await binary.promise
    expect(received).toEqual(data)
    expect(received.buffer.byteLength).toBe(data.byteLength)
    const reading = source.readNextChunk()
    if (ending === 'truncated') {
      await expect(reading).rejects.toBeInstanceOf(NetworkError)
      return
    }
    // Let the pending read consume the queued part before cancelling.
    await Promise.resolve()
    source.cancel()
    const close = [encode.closeAck(1, 1, 2), encode.closeDone(1, 1, 3)]
    const [closed] = await Promise.all([post(encodeSseRequest({ connId }, close)), expect(reading).resolves.toBeNull()])
    expect(closed.statusCode).toBe(200)
  } finally {
    channel.abort()
    streamChannel.abort()
    await reply.cancel()
  }
})
