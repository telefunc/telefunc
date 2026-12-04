// A page's lossy sends on a 400 kbit/s link of 100 ms round trip, on a controlled clock: the page's real channel and
// WebSocket transport, the server's real receiver of the wire (`Ingress`), and a simulated network between them.

import { afterEach, beforeEach, expect, test, vi } from 'vitest'
import { ClientChannel } from './ClientChannel.js'
import { decode, encode, isOneFrame, messageFrames } from '../../wire/frame.js'
import { TAG } from '../../wire/tags.js'
import { Ingress, countsFrontier } from '../../flowControl/PathEstimate.js'
import { WIRE_MAX_RAW_FRAME_BYTES } from '../../constants.js'

/** The link: bytes per ms, and ms each way. */
const RATE = 50
const ONE_WAY = 50
/** Each value's bytes: its id and when it was sent, the rest padding. */
const VALUE_BYTES = 1_000

/** The page's `WebSocket` on the simulated link: the server reads what it carries at `RATE`, `ONE_WAY` ms after it went
 *  on the link, and its receipts come back `ONE_WAY` ms later. */
class LinkedWebSocket {
  static OPEN = 1
  static last: LinkedWebSocket | null = null
  /** The server's session, and the last seq it read: a wire that drops keeps both. */
  static sessionId = crypto.randomUUID()
  static lastSeq = 0
  onopen: (() => void) | null = null
  onclose: ((ev?: { code: number; reason: string }) => void) | null = null
  onerror: (() => void) | null = null
  onmessage: ((ev: { data: ArrayBuffer }) => void) | null = null
  binaryType = 'blob'
  readyState = 1
  /** When the link is free for the next byte. */
  private freeAt = 0
  /** The bytes that count the page sent, and those the server read. */
  sentBytes = 0
  readBytes = 0
  /** The bytes in flight as each message went, and when. */
  readonly flights: { at: number; bytes: number }[] = []
  /** The values the server read: when each was sent, and when it was read. */
  readonly delivered: { sentAt: number; at: number }[] = []
  private ix = 0
  /** The server dropped the wire: nothing more crosses it. */
  private dropped = false
  private readonly ingress = new Ingress({
    sendReceipt: (frame) => setTimeout(() => this.dropped || this.onmessage?.({ data: frame.slice().buffer }), ONE_WAY),
  })

  constructor(_url: string) {
    LinkedWebSocket.last = this
    queueMicrotask(() => this.onopen?.())
  }

  send(message: Uint8Array<ArrayBuffer>): void {
    const frames = isOneFrame(message) ? [message] : [...messageFrames(message)]
    for (const frame of frames) if (countsFrontier(frame)) this.sentBytes += frame.byteLength
    this.flights.push({ at: performance.now(), bytes: this.sentBytes - this.readBytes })
    this.freeAt = Math.max(this.freeAt, performance.now()) + message.byteLength / RATE
    setTimeout(() => this.read(frames), this.freeAt + ONE_WAY - performance.now())
  }

  private read(frames: Uint8Array<ArrayBuffer>[]): void {
    if (this.dropped) return
    const now = performance.now()
    this.ingress.arrived(now)
    for (const raw of frames) {
      if (countsFrontier(raw)) {
        this.ingress.counted(raw.byteLength)
        this.readBytes += raw.byteLength
      }
      const frame = decode(raw)
      if (frame.tag === TAG.RECONCILE) {
        this.ix = frame.payload.open[0]?.ix ?? 0
        this.onmessage?.({ data: reconciled(this.ix, LinkedWebSocket.lastSeq).buffer })
      } else if (frame.tag === TAG.RECEIPT_REQ) {
        this.ingress.marked(frame.mark, frame.demand !== null)
      } else if (frame.tag === TAG.BINARY) {
        this.delivered.push({ sentAt: new DataView(frame.data.buffer, frame.data.byteOffset).getFloat64(0), at: now })
        // The server grants far ahead, so that only the path paces the page.
        const lastSeq = frame.seq
        LinkedWebSocket.lastSeq = lastSeq
        this.ingress.grant(this.ix, () => ({ ix: this.ix, lastSeq, byteLimit: 1e9, msgLimit: 1e6 }), 'flow-control')
      }
    }
  }

  close(): void {
    this.readyState = 3
    this.onclose?.()
  }

  drop(): void {
    this.dropped = true
    this.readyState = 3
    this.onclose?.({ code: 1006, reason: '' })
  }
}

function reconciled(ix: number, lastSeq: number) {
  return encode.reconciled({
    sessionId: LinkedWebSocket.sessionId,
    open: [{ ix, lastSeq }],
    reconnectTimeout: 60_000,
    idleTimeout: 60_000,
    pingInterval: 100_000,
    maxFrameBytes: WIRE_MAX_RAW_FRAME_BYTES,
    creditWindow: 1_000_000,
    sseFlushThrottle: 300,
    ssePostIdleFlushDelay: 50,
    transports: ['ws'],
  })
}

const realWebSocket = globalThis.WebSocket
beforeEach(() => {
  LinkedWebSocket.sessionId = crypto.randomUUID()
  LinkedWebSocket.lastSeq = 0
  vi.useFakeTimers({ now: 0, toFake: ['Date', 'performance', 'setTimeout', 'clearTimeout'] })
  ;(globalThis as unknown as { WebSocket: unknown }).WebSocket = LinkedWebSocket
})
afterEach(() => {
  vi.useRealTimers()
  ;(globalThis as unknown as { WebSocket: unknown }).WebSocket = realWebSocket
})

/** A channel attached on the link, which then sends a value of `VALUE_BYTES` at each of `times`, its id when it went. */
async function sendOnLink(times: number[]) {
  const channel = new ClientChannel({
    channelId: crypto.randomUUID(),
    connection: { telefuncUrl: 'http://test.local/_telefunc', transports: ['ws'], connectionKey: crypto.randomUUID() },
  })
  await vi.advanceTimersByTimeAsync(1_000)
  const start = performance.now()
  for (const at of times) {
    await vi.advanceTimersByTimeAsync(start + at - performance.now())
    const value = new Uint8Array(VALUE_BYTES)
    new DataView(value.buffer).setFloat64(0, performance.now())
    void channel.sendBinary(value, { lossy: true })
  }
  await vi.advanceTimersByTimeAsync(1_000)
  const ws = LinkedWebSocket.last
  if (ws === null) throw new Error('no socket')
  channel.abort()
  return { ws, start }
}

test("a page sending twice what its link carries keeps about a round trip's worth in flight", async () => {
  // A value each 10 ms for 5 s: 100 kB/s on a 50 kB/s link, whose round trip carries 5 kB.
  const { ws, start } = await sendOnLink(Array.from({ length: 500 }, (_, i) => i * 10))
  // Once a second measured the path: its round trip's worth past a gain of a quarter, and one more value.
  const measured = ws.flights.filter(({ at }) => at >= start + 1_000).map(({ bytes }) => bytes)
  expect(Math.max(...measured)).toBeLessThanOrEqual(1.25 * RATE * 2 * ONE_WAY + VALUE_BYTES + 7)
  expect(ws.delivered.length).toBeGreaterThan(200)
})

test('a page sending as fast as its link carries behind a 250 ms burst skips to its newest value', async () => {
  // 12.5 kB at once, then a value each 20 ms for 5 s: 50 kB/s on a 50 kB/s link.
  const { ws, start } = await sendOnLink([
    ...Array.from({ length: 12 }, () => 0),
    ...Array.from({ length: 250 }, (_, i) => 20 + i * 20),
  ])
  const late = ws.delivered.filter(({ sentAt }) => sentAt - start >= 4_000)
  // The newest value arrives, and those of the last second within 250 ms of their send.
  expect(late.at(-1)?.sentAt).toBe(start + 5_000)
  expect(Math.max(...late.map(({ sentAt, at }) => at - sentAt))).toBeLessThan(250)
})

test('a wire that drops while lossy values wait goes on to the newest on the next one', async () => {
  const channel = new ClientChannel({
    channelId: crypto.randomUUID(),
    connection: { telefuncUrl: 'http://test.local/_telefunc', transports: ['ws'], connectionKey: crypto.randomUUID() },
  })
  await vi.advanceTimersByTimeAsync(1_000)
  const first = LinkedWebSocket.last
  // A value each 10 ms for 2 s, twice what the link carries: values wait in the mailbox as the wire drops.
  for (let id = 0; id < 200; id++) {
    const value = new Uint8Array(VALUE_BYTES)
    new DataView(value.buffer).setFloat64(0, id)
    void channel.sendBinary(value, { lossy: true })
    await vi.advanceTimersByTimeAsync(10)
  }
  first?.drop()
  await vi.advanceTimersByTimeAsync(5_000)
  const next = LinkedWebSocket.last
  expect(next).not.toBe(first)
  const ids = [...(first?.delivered ?? []), ...(next?.delivered ?? [])].map(({ sentAt }) => sentAt)
  expect(next?.delivered.length).toBeGreaterThan(0)
  // Each once, in order, through the newest.
  expect(ids).toEqual([...new Set(ids)].sort((a, b) => a - b))
  expect(ids.at(-1)).toBe(199)
  channel.abort()
})
