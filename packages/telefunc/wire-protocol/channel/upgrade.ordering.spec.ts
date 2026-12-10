import { expect, test } from 'vitest'
import { defined } from '../defined.fixture.js'
import { ChannelMux, type ServerTransport } from './server/ChannelMux.js'
import { ServerChannel } from './server/ServerChannel.js'
import { decode, encode, type DecodedFrame } from '../wire/frame.js'
import { TAG } from '../wire/tags.js'
import {
  CHANNEL_TRANSPORT,
  UPGRADE_EARLY_BYTES,
  UPGRADE_EARLY_POOL_BYTES,
  WIRE_MAX_RAW_FRAME_BYTES,
} from '../constants.js'
import { PREPARE_MAX_FRAME_BYTES, WIRE_MAX_CTRL_FRAME_BYTES } from '../wire/payloads.js'
import { concat } from '../wire/envelope.js'
import { PathEstimate } from '../flowControl/PathEstimate.js'

function createHarness() {
  const mux = new ChannelMux()
  const wire = () => {
    const conn = {}
    const sent: DecodedFrame[] = []
    let terminated = false
    const transport: ServerTransport<object> = {
      getConnId: () => null,
      type: CHANNEL_TRANSPORT.SSE,
      wholeMessages: false,
      sendNow: (_conn, frame) => sent.push(decode(frame)),
      bufferedAmount: () => 0,
      queueOf: () => ({
        waitingPublishes: () => 0,
        dropUngiven: () => 0,
        dropWaitingPublishes() {},
        dropWaitingFrom() {},
        copiedBytes: 0,
        whenTaken() {},
        whenLetGo: (onLetGo) => onLetGo(),
        path: new PathEstimate(),
        receipt() {},
        waitsForRoom() {},
        seal: (last) => sent.push(decode(last)),
        takenAt: 0,
      }),
      close: () => {
        terminated = true
      },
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

async function setupUpgrade() {
  const h = createHarness()
  const old = h.wire()
  const probe = h.wire()
  await old.deliver(
    encode.reconcile({
      sessionId: crypto.randomUUID(),
      attempt: 1,
      open: [{ id: 'A', ix: 0, lastSeq: 0, initial: true }],
    }),
  )
  const sessionId = old.sessionId()
  expect(sessionId).toBeTypeOf('string')
  await probe.deliver(encode.prepare({ attempt: 2, sessionId: defined(sessionId), upgradeId: 'upgrade-1' }))
  const barrier = encode.barrier({
    sessionId: sessionId!,
    upgradeId: 'upgrade-1',
    open: [{ id: 'A', ix: 0, lastSeq: 2 }],
  })
  return { ...h, old, probe, sessionId: sessionId!, barrier }
}

test('an old-wire frame queued before the barrier is dispatched before the session rotates', async () => {
  const h = await setupUpgrade()
  await Promise.all([
    h.old.deliver(encode.text(0, '111', 1)),
    h.old.deliver(encode.text(0, '222', 2)),
    h.old.deliver(h.barrier),
  ])
  expect(h.received).toEqual([111, 222])
  expect(h.probe.sent.filter((frame) => frame.tag === TAG.RECONCILED)).toHaveLength(1)
})

test('a concurrent ordinary claim of the old session loses to the barrier commit', async () => {
  const h = await setupUpgrade()
  const claimant = h.wire()
  await Promise.all([
    h.old.deliver(h.barrier),
    claimant.deliver(encode.reconcile({ sessionId: h.sessionId, attempt: 3, open: [{ id: 'A', ix: 0, lastSeq: 1 }] })),
  ])
  expect(h.probe.sent.filter((frame) => frame.tag === TAG.RECONCILED)).toHaveLength(1)
  expect(claimant.terminated()).toBe(true)
  expect(claimant.sent.filter((frame) => frame.tag === TAG.RECONCILED)).toHaveLength(0)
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
  return ready?.tag === TAG.READY ? ready.payload.earlyBytes : undefined
}

test('a PREPARE padded past its cap ends its probe unread, and stages nothing', async () => {
  const h = createHarness()
  const sessionId = await openSession(h)
  const legal = encode.prepare({ attempt: 2, sessionId, upgradeId: crypto.randomUUID() })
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
    await probe.deliver(encode.prepare({ attempt: 2, sessionId, upgradeId: crypto.randomUUID() }))
    probes.push(probe)
  }
  const granted = probes.map((probe) => earlyBytesOf(probe.sent))
  expect(granted.slice(0, fullStages)).toEqual(Array(fullStages).fill(UPGRADE_EARLY_BYTES))
  expect(granted.at(-1)).toBe(0)
  expect(probes.some((probe) => probe.terminated())).toBe(false)

  defined(probes[0]).close()
  const sessionId = await openSession(h)
  const next = h.wire()
  await next.deliver(encode.prepare({ attempt: 2, sessionId, upgradeId: crypto.randomUUID() }))
  expect(earlyBytesOf(next.sent)).toBe(UPGRADE_EARLY_BYTES)
})
