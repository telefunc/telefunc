import { describe, expect, test } from 'vitest'

import {
  decode,
  decodeClientFrame,
  encode,
  isOneFrame,
  lengthBytes,
  messageFrames,
  writeMessageFrame,
} from '../wire/frame.js'
import { WIRE_ERROR_CODE, TAG } from '../wire/tags.js'
import {
  WIRE_MAX_CTRL_FRAME_BYTES,
  type BarrierPayload,
  type ReconcilePayload,
  type ReconciledPayload,
} from '../wire/payloads.js'
import { ProtocolViolationError } from '../wire/protocolViolation.js'
import { CHANNEL_TRANSPORT, MAX_CHANNELS_PER_CONNECTION, UPGRADE_MAX_ID_BYTES } from '../constants.js'

const clientFrame = (raw: Uint8Array<ArrayBuffer>) => decodeClientFrame(raw, 64 * 1024)
const hostile = (build: (payload: never) => Uint8Array<ArrayBuffer>, payload: unknown) => build(payload as never)
const goodOpen = [{ id: 'A', ix: 0, lastSeq: 1 }]
const reconciled = (extra: Partial<ReconciledPayload> = {}): ReconciledPayload => ({
  sessionId: 's',
  open: [],
  reconnectTimeout: 1,
  idleTimeout: 2,
  pingInterval: 3,
  maxFrameBytes: 10,
  creditWindow: 8,
  sseFlushThrottle: 6,
  ssePostIdleFlushDelay: 7,
  transports: [CHANNEL_TRANSPORT.SSE, CHANNEL_TRANSPORT.WS],
  ...extra,
})

test('a WINDOW reports the last seq and how long the page held its report', () => {
  expect(decode(encode.window(2, 1024, 7, 650))).toEqual({
    tag: TAG.WINDOW,
    index: 2,
    bytes: 1024,
    lastSeq: 7,
    heldMs: 650,
  })
  expect(decode(encode.window(2, 1024, 7, 70_000))).toMatchObject({ heldMs: 65_535 })
})

test('a WANT with subscription parts fits in a WebSocket message alone or followed by another frame', () => {
  const want = { version: 1, text: false, binary: true, parts: { tracks: ['cursor'] } }
  const subscribe = encode.want(2, want)
  const signal = encode.msgWindow(2, 4)
  const message = new Uint8Array(lengthBytes(TAG.WANT) + subscribe.byteLength + signal.byteLength)
  const at = writeMessageFrame(message, 0, subscribe, true)
  writeMessageFrame(message, at, signal, false)

  const wanted = { tag: TAG.WANT, index: 2, want }
  expect(isOneFrame(subscribe)).toBe(true)
  expect(clientFrame(subscribe)).toEqual(wanted)
  expect(isOneFrame(message)).toBe(false)
  expect([...messageFrames(message)].map(clientFrame)).toEqual([wanted, { tag: TAG.MSG_WINDOW, index: 2, count: 4 }])
})

describe('upgrade wire vocabulary', () => {
  test('PREPARE and READY round-trip', () => {
    const prepare = { upgradeId: 'upg-1', sessionId: 'sess-0', attempt: 2 }
    expect(decode(encode.prepare(prepare))).toEqual({ tag: TAG.PREPARE, payload: prepare })
    expect(decode(encode.ready({ upgradeId: 'upg-9' }))).toEqual({ tag: TAG.READY, payload: { upgradeId: 'upg-9' } })
  })

  test('a BARRIER round-trips at one entry, and with every channel a connection may hold under the longest id', () => {
    const one: BarrierPayload = { sessionId: 'sess-0', upgradeId: 'upg-1', open: goodOpen }
    expect(decode(encode.barrier(one))).toEqual({ tag: TAG.BARRIER, payload: one })
    const open = Array.from({ length: MAX_CHANNELS_PER_CONNECTION }, (_, ix) => ({
      id: String(ix).padStart(UPGRADE_MAX_ID_BYTES, 'x'),
      ix: 0xffff - ix,
      lastSeq: Number.MAX_SAFE_INTEGER,
      initial: true as const,
      want: { version: 0xffffffff, text: false, binary: false },
      probe: 0xffffffff,
    }))
    // Its ids at the length Telefunc issues them (`crypto.randomUUID()`'s), the longest the server takes.
    const max: BarrierPayload = { sessionId: 'x'.repeat(36), upgradeId: 'y'.repeat(36), open }
    const encoded = encode.barrier(max)
    // The byte cap is derived from the entry caps precisely so this frame is admissible: a cap
    // that refuses the largest legal barrier would fail every client that hit the entry cap.
    expect(encoded.byteLength).toBeGreaterThan(MAX_CHANNELS_PER_CONNECTION * UPGRADE_MAX_ID_BYTES)
    expect(encoded.byteLength).toBeLessThanOrEqual(WIRE_MAX_CTRL_FRAME_BYTES)
    expect(decodeClientFrame(encoded, WIRE_MAX_CTRL_FRAME_BYTES)).toEqual({ tag: TAG.BARRIER, payload: max })
  })

  test('a RECONCILED round-trips the commit upgradeId', () => {
    const payload = reconciled({ open: [{ ix: 0, lastSeq: 3 }], upgradeId: 'upg-1' })
    expect(decode(encode.reconciled(payload))).toEqual({ tag: TAG.RECONCILED, payload })
  })
})

describe('decodeClientFrame — hostile schemas', () => {
  const badReconcile: [string, Record<string, unknown>][] = [
    ['no sessionId', { open: goodOpen }],
    ['a non-string sessionId', { sessionId: 7, open: goodOpen }],
    ['open that is not an array', { sessionId: 's', open: 'nope' }],
    ['an entry with a non-string id', { sessionId: 's', open: [{ id: 7, ix: 0, lastSeq: 0 }] }],
    ['an entry with a non-integer ix', { sessionId: 's', open: [{ id: 'A', ix: 1.5, lastSeq: 0 }] }],
    ['an entry with a negative ix', { sessionId: 's', open: [{ id: 'A', ix: -1, lastSeq: 0 }] }],
    ['an entry with an overflowing ix', { sessionId: 's', open: [{ id: 'A', ix: 0x10000, lastSeq: 0 }] }],
    ['duplicate ix entries', { sessionId: 's', open: [...goodOpen, { id: 'B', ix: goodOpen[0]!.ix, lastSeq: 0 }] }],
    ['an entry with a non-integer lastSeq', { sessionId: 's', open: [{ id: 'A', ix: 0, lastSeq: 'x' }] }],
    ['an entry with a negative lastSeq', { sessionId: 's', open: [{ id: 'A', ix: 0, lastSeq: -3 }] }],
    ['an entry with an overflowing lastSeq', { sessionId: 's', open: [{ id: 'A', ix: 0, lastSeq: 2 ** 53 }] }],
    [
      'an entry whose initial is not literally true',
      { sessionId: 's', open: [{ id: 'A', ix: 0, lastSeq: 0, initial: 'yes' }] },
    ],
    ['a null entry', { sessionId: 's', open: [null] }],
  ]
  test.each(badReconcile)('a RECONCILE with %s is refused', (_name, payload) => {
    expect(() => clientFrame(hostile(encode.reconcile, payload))).toThrow(ProtocolViolationError)
  })

  test('control: every legal RECONCILE shape passes', () => {
    const legal: ReconcilePayload[] = [
      { sessionId: 's', open: goodOpen },
      { sessionId: 's', open: [{ id: 'A', ix: 0, lastSeq: 0, initial: true }] },
      { sessionId: 's', open: [{ id: 'A', ix: 0xffff, lastSeq: 0xffffffff }] },
      { sessionId: 's', open: [] },
    ]
    for (const payload of legal) expect(clientFrame(encode.reconcile(payload)).tag).toBe(TAG.RECONCILE)
  })

  const badBarrier: [string, Record<string, unknown>][] = [
    ['no sessionId', { upgradeId: 'u', open: goodOpen }],
    ['an empty sessionId', { sessionId: '', upgradeId: 'u', open: goodOpen }],
    ['a non-string sessionId', { sessionId: 7, upgradeId: 'u', open: goodOpen }],
    ['no upgradeId', { sessionId: 's', open: goodOpen }],
    ['an empty upgradeId', { sessionId: 's', upgradeId: '', open: goodOpen }],
    ['a non-string upgradeId', { sessionId: 's', upgradeId: 7, open: goodOpen }],
    ['open that is not an array', { sessionId: 's', upgradeId: 'u', open: 'nope' }],
    [
      'an entry with an overflowing ix',
      { sessionId: 's', upgradeId: 'u', open: [{ id: 'A', ix: 0x10000, lastSeq: 0 }] },
    ],
  ]
  test.each(badBarrier)('a BARRIER with %s is refused', (_name, payload) => {
    expect(() => clientFrame(hostile(encode.barrier, payload))).toThrow(ProtocolViolationError)
  })

  test('a BARRIER over the byte cap is refused BEFORE it is parsed', () => {
    // Payload is zero bytes — not JSON. If the cap were checked after `decode`, the failure would
    // be the parser's ('payload is not JSON'); naming the cap proves nothing parsed it.
    const oversize = new Uint8Array(WIRE_MAX_CTRL_FRAME_BYTES + 1) as Uint8Array<ArrayBuffer>
    oversize[0] = TAG.BARRIER
    expect(() => decodeClientFrame(oversize, WIRE_MAX_CTRL_FRAME_BYTES)).toThrow('upgrade frame over byte cap')

    const legal = encode.barrier({ sessionId: 's', upgradeId: 'u', open: goodOpen })
    expect(decodeClientFrame(legal, WIRE_MAX_CTRL_FRAME_BYTES).tag).toBe(TAG.BARRIER)
  })

  const nonObjects: [string, unknown][] = [
    ['null', null],
    ['a bare string', 'nope'],
    ['a number', 7],
    ['an array', []],
  ]
  test.each(nonObjects)('a PREPARE payload that is %s is a violation, not a TypeError', (_name, payload) => {
    expect(() => clientFrame(hostile(encode.prepare, payload))).toThrow(ProtocolViolationError)
  })
  test.each(nonObjects)('a RECONCILE payload that is %s is a violation, not a TypeError', (_name, payload) => {
    expect(() => clientFrame(hostile(encode.reconcile, payload))).toThrow(ProtocolViolationError)
  })

  test('truncated bytes, unparsable JSON and an unknown tag are all violations', () => {
    expect(() => clientFrame(new Uint8Array(2) as Uint8Array<ArrayBuffer>)).toThrow(ProtocolViolationError)
    const junk = encode.text(0, 'not json', 1)
    junk[0] = TAG.RECONCILE
    expect(() => clientFrame(junk)).toThrow(ProtocolViolationError)
    const unknown = encode.ping()
    unknown[0] = 0x7f
    expect(() => clientFrame(unknown)).toThrow(ProtocolViolationError)
  })
})

describe('decodeClientFrame — direction', () => {
  const serverOnly: [string, Uint8Array<ArrayBuffer>][] = [
    ['PONG', encode.pong()],
    ['FIN', encode.fin()],
    ['READY', encode.ready({ upgradeId: 'u' })],
    ['STREAM_REQUEST_OPEN_ACK', encode.streamRequestOpenAck()],
    ['PUBLISH', encode.publish(JSON.stringify(1), { seq: 9, timestamp: 1700000000000 })],
    ['PUBLISH_BINARY', encode.publishBinary(new Uint8Array(14), { seq: 9, timestamp: 1700000000000 })],
    ['PUBLISH_TO', encode.publishTo(0, 1)],
    ['RECONCILED', encode.reconciled(reconciled())],
    ['WANTED', encode.wanted(0, 1)],
  ]
  test.each(serverOnly)('a client-sent %s is refused', (_name, frame) => {
    expect(() => clientFrame(frame)).toThrow(ProtocolViolationError)
  })

  const clientLegal: [string, Uint8Array<ArrayBuffer>][] = [
    ['PING', encode.ping()],
    ['RECONCILE', encode.reconcile({ sessionId: crypto.randomUUID(), attempt: 1, open: goodOpen })],
    ['PREPARE', encode.prepare({ attempt: 2, upgradeId: 'u', sessionId: 's' })],
    ['BARRIER', encode.barrier({ upgradeId: 'u', sessionId: 's', open: goodOpen })],
    ['TEXT', encode.text(0, '"hi"', 1)],
    ['BINARY', encode.binary(0, new Uint8Array([1]), 1)],
    ['TEXT_ACK_REQ', encode.textAckReq(0, '"hi"', 1)],
    ['BINARY_ACK_REQ', encode.binaryAckReq(0, new Uint8Array([1]), 1)],
    ['ACK_RES', encode.ackRes(0, 1, 1, '"ok"')],
    ['PUBLISH_ACK_REQ', encode.publishAckReq(0, '"hi"', 1)],
    ['PUBLISH_BINARY_ACK_REQ', encode.publishBinaryAckReq(0, new Uint8Array([1]), 1)],
    ['CLOSE', encode.close(0, 1_000, 1)],
    ['CLOSE_ACK', encode.closeAck(0, 1, 1)],
    ['ABORT', encode.abort(0, JSON.stringify('nope'), 1)],
    ['ERROR', encode.error(0, WIRE_ERROR_CODE.LOST, 1)],
    ['WINDOW', encode.window(0, 1_024, 7)],
    ['MSG_WINDOW', encode.msgWindow(0, 8)],
    ['BDP_PING', encode.bdpPing(0, 1)],
    ['BDP_PING_ACK', encode.bdpPingAck(0, 1, 0, 50)],
    ['WANT', encode.want(0, { version: 1, text: true, binary: false })],
  ]
  test.each(clientLegal)('control: a client-sent %s passes', (_name, frame) => {
    expect(clientFrame(frame).tag).toBe(frame[0])
  })
})
