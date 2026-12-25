import { expect, test, vi } from 'vitest'
import { defined } from '../defined.fixture.js'
import { ChannelMux, type ServerTransport } from './server/ChannelMux.js'
import { ServerChannel } from './server/ServerChannel.js'
import {
  decode,
  encode,
  isOneFrame,
  lengthBytes,
  messageFrames,
  writeMessageFrame,
  type DecodedFrame,
} from '../wire/frame.js'
import { TAG } from '../wire/tags.js'
import {
  CHANNEL_TRANSPORT,
  UPGRADE_EARLY_BYTES,
  UPGRADE_EARLY_POOL_BYTES,
  WIRE_MAX_RAW_FRAME_BYTES,
} from '../constants.js'
import { PREPARE_MAX_FRAME_BYTES, WIRE_MAX_CTRL_FRAME_BYTES, type ReconcileOpenEntry } from '../wire/payloads.js'
import { concat } from '../wire/envelope.js'
import { PathEstimate } from '../flowControl/PathEstimate.js'

/** A mux and its wires: SSE ones, whose frames go one by one, and WebSockets, whose frames go in messages. */
function createHarness() {
  const mux = new ChannelMux()
  const wire = (kind: 'sse' | 'ws' = 'sse') => {
    const conn = {}
    const sent: DecodedFrame[] = []
    let terminated = false
    const close = () => {
      terminated = true
    }
    const transport: ServerTransport<object> =
      kind === 'ws'
        ? {
            getConnId: () => null,
            type: CHANNEL_TRANSPORT.WS,
            wholeMessages: true,
            sendNow: (_conn, message) => {
              for (const frame of isOneFrame(message) ? [message] : messageFrames(message)) sent.push(decode(frame))
            },
            bufferedAmount: () => 0,
            close,
          }
        : {
            getConnId: () => null,
            type: CHANNEL_TRANSPORT.SSE,
            wholeMessages: false,
            sendNow: (_conn, frame) => sent.push(decode(frame)),
            bufferedAmount: () => 0,
            queueOf: () => ({
              dataWaits: () => false,
              waitingPublishes: () => 0,
              dropUngiven: () => 0,
              dropWaitingPublishes() {},
              dropWaitingFrom() {},
              copiedBytes: 0,
              lastSentAt: 0,
              bind() {},
              endTask() {},
              whenLetGo: (onLetGo) => onLetGo(),
              path: new PathEstimate(),
              receipt() {},
              waitsForRoom() {},
              seal: (last) => sent.push(decode(last)),
            }),
            close,
          }
    mux.onWireOpen(conn, transport)
    return {
      sent,
      /** The id the last RECONCILED gave this wire. */
      sessionId: () => {
        const reconciled = sent.filter((frame) => frame.tag === TAG.RECONCILED).at(-1)
        return reconciled?.tag === TAG.RECONCILED ? reconciled.payload.sessionId : undefined
      },
      terminated: () => terminated,
      deliver: (frame: Uint8Array<ArrayBuffer>) => mux.onWireMessage(conn, frame),
      close: () => mux.onWireClosed(conn, 'transient'),
    }
  }
  const channel = new ServerChannel<number, never>({ id: 'A' })
  const received: number[] = []
  channel.listen((value) => received.push(value))
  mux.registerChannel(channel)
  return { mux, wire, received }
}

type Wire = ReturnType<ReturnType<typeof createHarness>['wire']>

/** The frames a wire's socket took, the WebSocket's batched in a microtask. */
const settle = () => new Promise((resolve) => setTimeout(resolve, 0))

const tagsOf = (wire: Wire) => wire.sent.map((frame) => frame.tag)
const isCommitted = (frame: DecodedFrame) => frame.tag === TAG.READY && frame.payload === null
const committedOn = (wire: Wire) => wire.sent.some(isCommitted)

/** Channel A's session on its SSE wire, and a probe WebSocket staged for it under attempt 2. */
async function setupUpgrade(open: ReconcileOpenEntry[] = [{ id: 'A', ix: 0, lastSeq: 0, initial: true }]) {
  const h = createHarness()
  const old = h.wire()
  const probe = h.wire('ws')
  await old.deliver(encode.reconcile({ sessionId: crypto.randomUUID(), attempt: 1, open }))
  const sessionId = defined(old.sessionId())
  await probe.deliver(encode.prepare({ attempt: 2, sessionId }))
  await settle()
  return { ...h, old, probe, sessionId }
}

test("frames the page sends on the probe before the commit run once it committed, behind every frame of the old wire's", async () => {
  const h = await setupUpgrade()
  const early = h.probe.deliver(encode.text(0, '333', 3))
  await h.old.deliver(encode.text(0, '111', 1))
  await settle()
  expect(h.received).toEqual([111])
  await Promise.all([h.old.deliver(encode.text(0, '222', 2)), h.old.deliver(encode.barrier(2)), early])
  await settle()
  expect(h.received).toEqual([111, 222, 333])
  // The probe's COMMITTED goes once the commit moved the session, and the old wire's FIN last on it.
  expect(committedOn(h.probe)).toBe(true)
  expect(tagsOf(h.old).at(-1)).toBe(TAG.FIN)
  expect(h.old.terminated()).toBe(false)
  expect(h.probe.terminated()).toBe(false)
})

test("the commit grants the page its channels' receive credit again, on the probe", async () => {
  const h = await setupUpgrade()
  await h.old.deliver(encode.barrier(2))
  await settle()
  const grants = h.probe.sent.filter((frame) => frame.tag === TAG.RECEIPT && frame.rows.some((row) => row.ix === 0))
  expect(grants).not.toHaveLength(0)
})

test('the old wire, draining to its FIN, ends with the probe that took its session', async () => {
  const h = await setupUpgrade()
  await h.old.deliver(encode.barrier(2))
  await settle()
  expect(committedOn(h.probe)).toBe(true)
  expect(h.old.terminated()).toBe(false)
  h.probe.close()
  expect(h.old.terminated()).toBe(true)
})

test('a PING the page sent before its BARRIER, arriving after it, sets no ping deadline on the old wire draining to its FIN', async () => {
  vi.useFakeTimers()
  try {
    const setup = setupUpgrade()
    await vi.advanceTimersByTimeAsync(0)
    const h = await setup
    await h.old.deliver(encode.barrier(2))
    await h.old.deliver(encode.ping())
    // Past the old wire's ping deadline, of 12.5 s, the probe pinging all along.
    for (let at = 0; at < 15_000; at += 1_000) {
      await h.probe.deliver(encode.ping())
      await vi.advanceTimersByTimeAsync(1_000)
    }
    expect(h.old.terminated()).toBe(false)
    expect(h.probe.terminated()).toBe(false)
  } finally {
    vi.useRealTimers()
  }
})

test("a RECONCILE that claims the session before the commit ends the probe, and the barrier's wire with it", async () => {
  const h = await setupUpgrade()
  const claimant = h.wire()
  await claimant.deliver(
    encode.reconcile({ sessionId: h.sessionId, attempt: 3, open: [{ id: 'A', ix: 0, lastSeq: 0 }] }),
  )
  expect(h.probe.terminated()).toBe(true)
  await h.old.deliver(encode.barrier(2))
  expect(h.old.terminated()).toBe(true)
  expect(committedOn(h.probe)).toBe(false)
  expect(claimant.sessionId()).toBe(h.sessionId)
})

test('a probe that sends past its early bytes before the commit ends alone, and its session stays on its wire', async () => {
  const h = await setupUpgrade()
  void h.probe.deliver(encode.text(0, `"${'x'.repeat(UPGRADE_EARLY_BYTES)}"`, 2))
  expect(h.probe.terminated()).toBe(true)
  await h.old.deliver(encode.text(0, '111', 1))
  // No stage takes the barrier: its probe closed, which the page learns of on its own.
  await h.old.deliver(encode.barrier(2))
  expect(h.received).toEqual([111])
  expect(h.old.terminated()).toBe(false)
  expect(tagsOf(h.old)).not.toContain(TAG.FIN)
})

test("a probe's RECEIPTs that let channels go count against its early bytes, its bare PINGs don't", async () => {
  const h = await setupUpgrade()
  const all = Array.from({ length: 1024 }, (_, ix) => ix)
  const receipt = encode.receipt({ frontier: 0, timing: null, released: all, rows: [] })
  const fit = Math.floor(UPGRADE_EARLY_BYTES / receipt.byteLength)
  const pongs = () => tagsOf(h.probe).filter((tag) => tag === TAG.PONG).length
  for (let i = 0; i < fit; i++) void h.probe.deliver(receipt)
  await settle()
  expect(h.probe.terminated()).toBe(false)
  expect(pongs()).toBe(0)
  for (let i = 0; i < 1024; i++) void h.probe.deliver(encode.ping())
  await settle()
  expect(h.probe.terminated()).toBe(false)
  expect(pongs(), 'each bare PING gets its PONG').toBe(1024)
  void h.probe.deliver(receipt)
  expect(h.probe.terminated()).toBe(true)
})

test("a channel the old wire awaits is the probe's to await from the commit, its frames held, its ATTACH_RESULT on the probe", async () => {
  const h = await setupUpgrade([{ id: 'B', ix: 1, lastSeq: 0, initial: true }])
  await h.old.deliver(encode.text(1, '111', 1))
  await h.old.deliver(encode.barrier(2))
  await settle()
  expect(committedOn(h.probe)).toBe(true)
  const received: number[] = []
  const channel = new ServerChannel<number, never>({ id: 'B' })
  channel.listen((value) => received.push(value))
  h.mux.registerChannel(channel)
  await settle()
  expect(received).toEqual([111])
  const attachResult = h.probe.sent.find((frame) => frame.tag === TAG.ATTACH_RESULT)
  expect(attachResult).toMatchObject({ index: 1, lastSeq: 1 })
  expect(tagsOf(h.old)).not.toContain(TAG.ATTACH_RESULT)
})

test('a control frame is bounded by what the protocol can describe, a data frame is not', async () => {
  const h = createHarness()
  const wire = h.wire()
  // A RECONCILE the checks take, padded with whitespace past the cap: one they refuse would be refused by the parser
  // either way, which is exactly what this has to distinguish — the cap has to reject it without parsing it.
  const legal = encode.reconcile({
    sessionId: crypto.randomUUID(),
    attempt: 1,
    open: [{ id: 'A', ix: 0, lastSeq: 0, initial: true }],
  })
  const oversize = concat(legal, new TextEncoder().encode(' '.repeat(WIRE_MAX_CTRL_FRAME_BYTES)))
  expect(oversize.byteLength).toBeGreaterThan(WIRE_MAX_CTRL_FRAME_BYTES)
  await wire.deliver(oversize)
  expect(wire.terminated()).toBe(true)
  expect(wire.sent.filter((frame) => frame.tag === TAG.RECONCILED)).toHaveLength(0)

  // The same byte count on the data plane is ordinary traffic: user payloads are why that limit
  // is 64 MiB, and applying it to control frames is what let a peer make the server parse one.
  const data = h.wire()
  await data.deliver(
    encode.reconcile({
      sessionId: crypto.randomUUID(),
      attempt: 1,
      open: [{ id: 'A', ix: 0, lastSeq: 0, initial: true }],
    }),
  )
  const big = encode.text(0, `"${'x'.repeat(oversize.byteLength)}"`, 1)
  expect(big.byteLength).toBeGreaterThan(WIRE_MAX_CTRL_FRAME_BYTES)
  expect(big.byteLength).toBeLessThan(WIRE_MAX_RAW_FRAME_BYTES)
  await data.deliver(big)
  expect(data.terminated()).toBe(false)
})

/** A session on its own SSE wire, the way a page opens one. */
async function openSession(h: ReturnType<typeof createHarness>): Promise<string> {
  const old = h.wire()
  await old.deliver(encode.reconcile({ sessionId: crypto.randomUUID(), attempt: 1, open: [] }))
  return defined(old.sessionId())
}

/** The early bytes the probe's READY granted, if one came. */
const earlyBytesOf = (sent: DecodedFrame[]) => {
  const ready = sent.find((frame) => frame.tag === TAG.READY)
  return ready?.tag === TAG.READY ? ready.payload?.earlyBytes : undefined
}

test('a PREPARE padded past its cap ends its probe unread, and stages nothing', async () => {
  const h = createHarness()
  const sessionId = await openSession(h)
  const legal = encode.prepare({ attempt: 2, sessionId })
  // Whitespace pads the JSON without changing what it says: the checks would take it, so only the cap refuses it.
  const padded = concat(legal, new TextEncoder().encode(' '.repeat(PREPARE_MAX_FRAME_BYTES)))
  const flooded = h.wire()
  await flooded.deliver(padded)
  expect(flooded.terminated()).toBe(true)
  expect(earlyBytesOf(flooded.sent)).toBeUndefined()

  const probe = h.wire()
  await probe.deliver(legal)
  expect(earlyBytesOf(probe.sent)).toBe(UPGRADE_EARLY_BYTES)
})

test("a stage past the early-byte pool is granted what the pool has left, down to nothing, and its probe's end gives it back", async () => {
  const h = createHarness()
  const fullStages = UPGRADE_EARLY_POOL_BYTES / UPGRADE_EARLY_BYTES
  const probes: ReturnType<typeof h.wire>[] = []
  for (let i = 0; i <= fullStages; i++) {
    const sessionId = await openSession(h)
    const probe = h.wire()
    await probe.deliver(encode.prepare({ attempt: 2, sessionId }))
    probes.push(probe)
  }
  const granted = probes.map((probe) => earlyBytesOf(probe.sent))
  expect(granted.slice(0, fullStages)).toEqual(Array(fullStages).fill(UPGRADE_EARLY_BYTES))
  expect(granted.at(-1)).toBe(0)
  expect(probes.some((probe) => probe.terminated())).toBe(false)

  defined(probes[0]).close()
  const sessionId = await openSession(h)
  const next = h.wire()
  await next.deliver(encode.prepare({ attempt: 2, sessionId }))
  expect(earlyBytesOf(next.sent)).toBe(UPGRADE_EARLY_BYTES)
})

/** `frames` in one WebSocket message, as a page's sender joins them. */
function oneMessage(...frames: Uint8Array<ArrayBuffer>[]): Uint8Array<ArrayBuffer> {
  let bytes = 0
  for (const [i, frame] of frames.entries())
    bytes += frame.byteLength + (i < frames.length - 1 ? lengthBytes(defined(frame[0])) : 0)
  const message = new Uint8Array(bytes)
  let at = 0
  for (const [i, frame] of frames.entries()) at = writeMessageFrame(message, at, frame, i < frames.length - 1)
  return message
}

test("a second PREPARE on a staged probe ends it, and the stage it had goes with it, a newer attempt's probe taking its place", async () => {
  const h = createHarness()
  const a = await openSession(h)
  const b = await openSession(h)
  const doubled = h.wire('ws')
  await doubled.deliver(
    oneMessage(encode.prepare({ attempt: 2, sessionId: a }), encode.prepare({ attempt: 2, sessionId: b })),
  )
  await settle()
  expect(doubled.terminated()).toBe(true)

  const probe = h.wire('ws')
  await probe.deliver(encode.prepare({ attempt: 2, sessionId: a }))
  expect(earlyBytesOf(probe.sent)).toBe(UPGRADE_EARLY_BYTES)
  const newer = h.wire('ws')
  await newer.deliver(encode.prepare({ attempt: 3, sessionId: a }))
  expect(probe.terminated()).toBe(true)
  expect(earlyBytesOf(newer.sent)).toBe(UPGRADE_EARLY_BYTES)
})
