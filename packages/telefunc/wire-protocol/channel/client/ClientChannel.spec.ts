import { afterEach, expect, test, vi } from 'vitest'
import { ClientChannel } from './ClientChannel.js'
import { ClientBroadcast } from './ClientBroadcast.js'
import { ChannelClosedError } from '../channelErrors.js'
import { HEADER } from '../../wire/header.js'
import { decode, encode, isOneFrame, messageFrames } from '../../wire/frame.js'
import { TAG } from '../../wire/tags.js'

afterEach(() => {
  vi.unstubAllGlobals()
})

/** The options of a page channel whose server never answers: what it sends waits for a wire. */
function silentServer() {
  vi.stubGlobal('fetch', () => new Promise<never>(() => {}))
  return {
    channelId: crypto.randomUUID(),
    key: 'room',
    connection: {
      telefuncUrl: 'http://test.local/_telefunc',
      transports: ['sse' as const],
      connectionKey: crypto.randomUUID(),
    },
  }
}

/** A value whose serialization aborts `channel`, as an app's getter may. */
const abortingValue = (channel: { abort(): void }) => ({
  get text() {
    channel.abort()
    return 'value'
  },
})

const settledSoon = <T>(promise: Promise<T>) =>
  Promise.race([promise, new Promise((_, reject) => setTimeout(() => reject(new Error('still pending')), 500))])

test('an acknowledged send whose value aborts the channel as it serializes rejects, as nothing answers it', async () => {
  const channel = new ClientChannel(silentServer())
  const sent = channel.send(abortingValue(channel), { ack: true })
  await expect(settledSoon(sent)).rejects.toThrow(ChannelClosedError)
})

test('a publish whose value aborts the broadcast as it serializes rejects, as nothing answers it', async () => {
  const broadcast = new ClientBroadcast(silentServer())
  const published = broadcast.publish(abortingValue(broadcast))
  await expect(settledSoon(published)).rejects.toThrow(ChannelClosedError)
})

test("a page on SSE alone refuses a frame past the server's limit, as the server would end its wire", () => {
  // Cloudflare's limit on one message.
  const limit = 33_554_432
  const channel = new ClientChannel({ ...silentServer(), maxFrameBytes: limit })
  const tooLarge = new Uint8Array(limit - HEADER + 1)
  const refusal = `the server accepts ${limit} at most`
  expect(() => channel.sendBinary(tooLarge)).toThrow(refusal)
  expect(() => channel.sendBinary(tooLarge, { lossy: true })).toThrow(refusal)
  const fitting = new Uint8Array(limit - HEADER)
  expect(() => channel.sendBinary(fitting, { lossy: true })).not.toThrow()
  expect(() => channel.sendBinary(tooLarge, { lossy: true })).toThrow(refusal)
  expect(() => channel.sendBinary(fitting)).not.toThrow()
})

/** A page's `WebSocket` whose server attaches the page's channel, accepting frames of `maxFrameBytes`, then reads
 *  nothing more: what the page sends past the path's first room waits. */
function stalledWebSocket(maxFrameBytes: number) {
  return class StalledWebSocket {
    static OPEN = 1
    onopen: (() => void) | null = null
    onclose: (() => void) | null = null
    onerror: (() => void) | null = null
    onmessage: ((ev: { data: ArrayBuffer }) => void) | null = null
    binaryType = 'blob'
    readyState = 1

    constructor(_url: string) {
      queueMicrotask(() => this.onopen?.())
    }

    send(message: Uint8Array<ArrayBuffer>): void {
      for (const raw of isOneFrame(message) ? [message] : messageFrames(message)) {
        const frame = decode(raw)
        if (frame.tag !== TAG.RECONCILE) continue
        const reconciled = encode.reconciled({
          sessionId: crypto.randomUUID(),
          open: [{ ix: frame.payload.open[0]?.ix ?? 0, lastSeq: 0 }],
          reconnectTimeout: 60_000,
          idleTimeout: 60_000,
          pingInterval: 100_000,
          maxFrameBytes,
          creditWindow: 1_000_000,
          sseFlushThrottle: 300,
          ssePostIdleFlushDelay: 50,
          transports: ['ws'],
        })
        queueMicrotask(() => this.onmessage?.({ data: reconciled.buffer }))
      }
    }

    close(): void {
      this.readyState = 3
      this.onclose?.()
    }
  }
}

test('a reliable send too large throws before the lossy value waiting goes, which still waits', async () => {
  const limit = 128 * 1024
  vi.stubGlobal('WebSocket', stalledWebSocket(limit))
  const channel = new ClientChannel({
    channelId: crypto.randomUUID(),
    connection: { telefuncUrl: 'http://test.local/_telefunc', transports: ['ws'], connectionKey: crypto.randomUUID() },
  })
  await channel.opened
  // Past the path's first room: the lossy value waits in the mailbox.
  channel.sendBinary(new Uint8Array(100_000))
  const sendSequenced = vi.spyOn(channel._connection, 'sendSequenced')
  const waiting = Uint8Array.of(19)
  channel.sendBinary(waiting, { lossy: true })
  expect(sendSequenced).not.toHaveBeenCalled()
  const refusal = `the server accepts ${limit} at most`
  expect(() => channel.sendBinary(new Uint8Array(limit - HEADER + 1))).toThrow(refusal)
  expect(() => channel.send('x'.repeat(limit))).toThrow(refusal)
  expect(sendSequenced).not.toHaveBeenCalled()
  // The next reliable send commits the waiting value first, then itself.
  const fitting = Uint8Array.of(23)
  channel.sendBinary(fitting)
  expect(sendSequenced.mock.calls.map(([, , , data]) => data)).toEqual([waiting, fitting])
  channel.abort()
})
