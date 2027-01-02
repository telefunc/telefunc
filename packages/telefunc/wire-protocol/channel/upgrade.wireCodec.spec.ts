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
import { PREPARE_MAX_FRAME_BYTES, type ReconcilePayload, type ReconciledPayload } from '../wire/payloads.js'
import { ProtocolViolationError } from '../wire/protocolViolation.js'
import { CHANNEL_TRANSPORT, MAX_CHANNELS_PER_CONNECTION } from '../constants.js'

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

test('a WANT with subscription parts fits in a WebSocket message alone or followed by another frame', () => {
  const want = { version: 1, text: false, binary: true, parts: { tracks: ['cursor'] } }
  const subscribe = encode.want(2, want)
  const next = encode.close(2, 100, 5)
  const message = new Uint8Array(lengthBytes(TAG.WANT) + subscribe.byteLength + next.byteLength)
  const at = writeMessageFrame(message, 0, subscribe, true)
  writeMessageFrame(message, at, next, false)

  const wanted = { tag: TAG.WANT, index: 2, want }
  expect(isOneFrame(subscribe)).toBe(true)
  expect(decodeClientFrame(subscribe)).toEqual(wanted)
  expect(isOneFrame(message)).toBe(false)
  expect([...messageFrames(message)].map(decodeClientFrame)).toEqual([wanted, decodeClientFrame(next)])
})

test('a PREPARE with its session id at the length Telefunc issues them and its attempt at its widest is under its cap', () => {
  const widest = encode.prepare({ sessionId: 'x'.repeat(36), attempt: 0xffffffff })
  expect(widest.byteLength).toBeLessThanOrEqual(PREPARE_MAX_FRAME_BYTES)
  expect(decodeClientFrame(widest).tag).toBe(TAG.PREPARE)
})

test("a RECEIPT_REQ names each channel once, no more than a connection's, each on a credit axis", () => {
  const rows = (length: number, axes = 3) => Array.from({ length }, (_, ix) => ({ ix, axes }))
  const receiptReq = (demandRows: { ix: number; axes: number }[]) =>
    decodeClientFrame(encode.receiptReq(1, { roundUs: 0, rows: demandRows }))
  expect(receiptReq(rows(MAX_CHANNELS_PER_CONNECTION))).toMatchObject({ tag: TAG.RECEIPT_REQ })
  expect(() => receiptReq(rows(MAX_CHANNELS_PER_CONNECTION + 1))).toThrow(ProtocolViolationError)
  expect(() => receiptReq([...rows(1), ...rows(1)])).toThrow(ProtocolViolationError)
  expect(() => receiptReq(rows(1, 0))).toThrow(ProtocolViolationError)
  expect(() => receiptReq(rows(1, 4))).toThrow(ProtocolViolationError)
})

test("a RECEIPT names each channel its sender let go once, no more than a connection's", () => {
  const timing = { mark: 1, arrivedMs: 2, writtenMs: 3, span: { mark: 0, us: 4 } }
  const rows = [{ ix: 9, lastSeq: 7, byteLimit: 1_024, msgLimit: 8 }]
  const receipt = (released: number[]) => encode.receipt({ frontier: 5, timing, released, rows })
  const all = Array.from({ length: MAX_CHANNELS_PER_CONNECTION }, (_, ix) => ix)
  expect(decodeClientFrame(receipt(all))).toEqual({ tag: TAG.RECEIPT, frontier: 5, timing, released: all, rows })
  expect(() => decodeClientFrame(receipt([...all, MAX_CHANNELS_PER_CONNECTION]))).toThrow(ProtocolViolationError)
  expect(() => decodeClientFrame(receipt([3, 3]))).toThrow(ProtocolViolationError)
  // Its section names at least one channel, whole, and comes with the flags of a timing echo or of none.
  const one = encode.receipt({ frontier: 5, timing: null, released: [3], rows: [] })
  const none = one.slice(0, -2)
  none[8] = 0
  const cut = one.slice(0, -1)
  const spanAlone = one.slice()
  spanAlone[7] = 6
  for (const frame of [none, cut, spanAlone]) expect(() => decodeClientFrame(frame)).toThrow(ProtocolViolationError)
})

test('a PING or a PONG carries nothing', () => {
  for (const frame of [encode.ping(), encode.pong()]) {
    const padded = new Uint8Array(frame.byteLength + 1)
    padded.set(frame)
    expect(() => decode(padded)).toThrow(ProtocolViolationError)
  }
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
    expect(() => decodeClientFrame(hostile(encode.reconcile, payload))).toThrow(ProtocolViolationError)
  })

  test('control: every legal RECONCILE shape passes', () => {
    const legal: ReconcilePayload[] = [
      { sessionId: 's', open: goodOpen },
      { sessionId: 's', open: [{ id: 'A', ix: 0, lastSeq: 0, initial: true }] },
      { sessionId: 's', open: [{ id: 'A', ix: 0xffff, lastSeq: 0xffffffff }] },
      { sessionId: 's', open: [] },
    ]
    for (const payload of legal) expect(decodeClientFrame(encode.reconcile(payload)).tag).toBe(TAG.RECONCILE)
  })

  const nonObjects: [string, unknown][] = [
    ['null', null],
    ['a bare string', 'nope'],
    ['a number', 7],
    ['an array', []],
  ]
  test.each(nonObjects)('a PREPARE payload that is %s is a violation, not a TypeError', (_name, payload) => {
    expect(() => decodeClientFrame(hostile(encode.prepare, payload))).toThrow(ProtocolViolationError)
  })
  test.each(nonObjects)('a RECONCILE payload that is %s is a violation, not a TypeError', (_name, payload) => {
    expect(() => decodeClientFrame(hostile(encode.reconcile, payload))).toThrow(ProtocolViolationError)
  })

  test('truncated bytes, unparsable JSON and an unknown tag are all violations', () => {
    expect(() => decodeClientFrame(new Uint8Array(2) as Uint8Array<ArrayBuffer>)).toThrow(ProtocolViolationError)
    const junk = encode.text(0, 'not json', 1)
    junk[0] = TAG.RECONCILE
    expect(() => decodeClientFrame(junk)).toThrow(ProtocolViolationError)
    const unknown = encode.ping()
    unknown[0] = 0x7f
    expect(() => decodeClientFrame(unknown)).toThrow(ProtocolViolationError)
  })
})

describe('decodeClientFrame — direction', () => {
  const serverOnly: [string, Uint8Array<ArrayBuffer>][] = [
    ['PONG', encode.pong()],
    ['FIN', encode.fin()],
    ['READY', encode.ready({ earlyBytes: 0 })],
    ['COMMITTED', encode.committed()],
    ['STREAM_REQUEST_OPEN_ACK', encode.streamRequestOpenAck()],
    ['PUBLISH', encode.publish(JSON.stringify(1), { seq: 9, timestamp: 1700000000000 })],
    ['PUBLISH_BINARY', encode.publishBinary(new Uint8Array(14), { seq: 9, timestamp: 1700000000000 })],
    ['PUBLISH_TO', encode.publishTo(0, 1)],
    ['RECONCILED', encode.reconciled(reconciled())],
    ['WANTED', encode.wanted(0, 1)],
  ]
  test.each(serverOnly)('a client-sent %s is refused', (_name, frame) => {
    expect(() => decodeClientFrame(frame)).toThrow(ProtocolViolationError)
  })

  const clientLegal: [string, Uint8Array<ArrayBuffer>][] = [
    ['PING', encode.ping()],
    ['RECONCILE', encode.reconcile({ sessionId: crypto.randomUUID(), attempt: 1, open: goodOpen })],
    ['PREPARE', encode.prepare({ attempt: 2, sessionId: 's' })],
    ['BARRIER', encode.barrier(2)],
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
    [
      'RECEIPT',
      encode.receipt({
        frontier: 7,
        timing: null,
        released: [3],
        rows: [{ ix: 0, lastSeq: 7, byteLimit: 1_024, msgLimit: 8 }],
      }),
    ],
    ['RECEIPT_REQ', encode.receiptReq(1, { roundUs: 50_000, rows: [{ ix: 0, axes: 1 }] })],
    ['WANT', encode.want(0, { version: 1, text: true, binary: false })],
  ]
  test.each(clientLegal)('control: a client-sent %s passes', (_name, frame) => {
    expect(decodeClientFrame(frame).tag).toBe(frame[0])
  })
})
