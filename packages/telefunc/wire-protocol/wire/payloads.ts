export {
  parseJsonPayload,
  parsePreparePayload,
  parseLeavePayload,
  parseReconcilePayload,
  isCallWant,
  isChannelId,
  MAX_U32,
  PREPARE_MAX_FRAME_BYTES,
  WIRE_MAX_CTRL_FRAME_BYTES,
  LEAVE_MAX_BYTES,
  LEAVE_FRAMES_MAX_BYTES,
}
export type {
  ReconcileOpenEntry,
  BroadcastKind,
  AttachState,
  Want,
  CallWant,
  ReconcilePayload,
  PreparePayload,
  LeavePayload,
  ReadyPayload,
  ReconciledPayload,
  UploadChainOffer,
}

import { MAX_CHANNELS_PER_CONNECTION, MAX_CHANNEL_ID_BYTES, type ChannelTransports } from '../constants.js'
import { ProtocolViolationError, assertProtocol } from './protocolViolation.js'
import { textDecoder } from './envelope.js'
import { HEADER } from './header.js'
import { hasProp } from '../../utils/hasProp.js'
import { isObject } from '../../utils/isObject.js'
import { utf8ByteLength } from '../../utils/utf8ByteLength.js'

// ===== Reconcile payloads (JSON-encoded after the header) =====

/** What a page wants to hear on a broadcast: `version` counts the changes the page made to it, so the server applies a
 *  want only over an older one, whichever way each came. `parts` is what an add-on built on the broadcast lets the page
 *  want beyond its two kinds, such as Room's members and tracks, as JSON the add-on reads. */
type Want = { version: number; text: boolean; binary: boolean; parts?: unknown }

/** A want a telefunction call carries, for the broadcast `channel` names. */
type CallWant = Want & { channel: string }

type ReconcileOpenEntry = {
  id: string
  ix: number
  lastSeq: number
  /** First reconcile: the server awaits it up to `connectTtl`, then an ATTACH_RESULT settles it; others fail fast. */
  initial?: true
  /** A broadcast's want as of this (re)attach, applied before its `onOpen` fires. */
  want?: Want
}

type BroadcastKind = 'text' | 'binary'

/** What a channel adds to its own RECONCILE entry. */
type AttachState = Pick<ReconcileOpenEntry, 'want'>

// ===== What the checks admit, which the control-frame cap counts =====

/** The largest `lastSeq` an entry may name. */
const MAX_LAST_SEQ = Number.MAX_SAFE_INTEGER
/** The largest want version an entry may carry. */
const MAX_U32 = 0xffffffff
/** The longest id Telefunc issues, a session's: `crypto.randomUUID()`'s. */
const ISSUED_ID_BYTES = 36

/** The widest entry the checks admit, its id aside: each key at its widest value. It has every key the type has, so
 *  the cap follows a key an entry gains. */
const WIDEST_ENTRY: Required<ReconcileOpenEntry> = {
  id: '',
  ix: 0xffff,
  lastSeq: MAX_LAST_SEQ,
  initial: true,
  want: { version: MAX_U32, text: false, binary: false },
}

/** An entry at its widest with its id at `MAX_CHANNEL_ID_BYTES`, and the separator after it. */
const WIDEST_ENTRY_BYTES = JSON.stringify(WIDEST_ENTRY).length + MAX_CHANNEL_ID_BYTES + 1
const WIDEST_ISSUED_ID = 'x'.repeat(ISSUED_ID_BYTES)
/** What a RECONCILE carries besides its entries: its ids at their widest, and every index released. */
const WIDEST_HEAD_BYTES =
  JSON.stringify({ sessionId: WIDEST_ISSUED_ID, attempt: MAX_U32, open: [], released: [] }).length +
  MAX_CHANNELS_PER_CONNECTION * (String(0xffff).length + 1)

/** Largest wire control frame the server will decode, checked on the raw bytes. Derived from what the checks admit,
 *  never picked: the widest RECONCILE lists every channel a connection may hold, each entry at its widest.
 *  A cap that refuses a legal frame is worse than no cap. */
const WIRE_MAX_CTRL_FRAME_BYTES = HEADER + MAX_CHANNELS_PER_CONNECTION * WIDEST_ENTRY_BYTES + WIDEST_HEAD_BYTES

/** Largest PREPARE the server reads, checked on its raw bytes. A PREPARE holds an id and a number, so only padding
 *  could make one larger. */
const PREPARE_MAX_FRAME_BYTES = 256

/** On a new wire it names every channel the page holds; on the wire of the session it names, with `released`, it names
 *  only the channels no RECONCILE named there yet, and `released` the ones the page let go since its last. */
type ReconcilePayload = {
  /** The page's session: the id the server gave it, or before that the one the page made. */
  sessionId: string
  /** The page's number for the wire it comes on, one more for each wire the page opens: what orders its attempts, on a
   *  wire that doesn't hold the session yet, where it is required. */
  attempt?: number
  open: ReconcileOpenEntry[]
  released?: number[]
}

type PreparePayload = {
  /** The session the probe is to take over. */
  sessionId: string
  /** The page's number for the probe, as a RECONCILE's `attempt` numbers its wire. */
  attempt: number
}

/** The page left for good: its session, and its last attempt, which none of its attempts may take the session back
 *  from. */
type LeavePayload = {
  sessionId: string
  attempt: number
}

/** Largest leave the server will read: the widest one the checks admit. */
const LEAVE_MAX_BYTES = JSON.stringify({ sessionId: WIDEST_ISSUED_ID, attempt: MAX_U32 } satisfies LeavePayload).length

/** The most a leave carries of the frames the server may lack, each with its length: a page's `keepalive` requests
 *  together get 64 KiB (Fetch standard). */
const LEAVE_FRAMES_MAX_BYTES = 48 * 1024

type ReadyPayload = {
  /** What the probe may send before its upgrade commits: the bytes its receiver counts (`countsFrontier`). */
  earlyBytes: number
  /** The uploads the probe's uplink moves to once the upgrade commits, as a RECONCILED's `uploadChain`. */
  uploadChain?: UploadChainOffer
}

/** The streaming POSTs a WebSocket's uplink can move to, where the server offers them: the chain's ID and the home they
 *  go to. */
type UploadChainOffer = { id: string; home?: string }

/** Per-channel acknowledgment: the server confirms each `ix` it attached and tells the
 *  client which `lastSeq` it has on file, so the client can replay frames after that. */
type ReconciledPayload = {
  sessionId: string
  open: { ix: number; lastSeq: number }[]
  reconnectTimeout: number
  idleTimeout: number
  pingInterval: number
  /** The largest frame the server takes, on any wire. */
  maxFrameBytes: number
  /** The largest credit window, each way. */
  creditWindow: number
  sseFlushThrottle: number
  ssePostIdleFlushDelay: number
  transports: ChannelTransports
  uploadChain?: UploadChainOffer
}

function parseJsonPayload(payload: Uint8Array): unknown {
  try {
    return JSON.parse(textDecoder.decode(payload))
  } catch {
    throw new ProtocolViolationError('payload is not JSON')
  }
}

function asObject(value: unknown): Record<string, unknown> {
  assertProtocol(isObject(value) && !Array.isArray(value), 'payload is not an object')
  return value
}

function isUint(value: unknown, max: number): value is number {
  return Number.isInteger(value) && (value as number) >= 0 && (value as number) <= max
}

/** The bytes `value` takes in a frame's JSON, its quotes aside: what the control-frame cap counts. */
function jsonBytes(value: string): number {
  return utf8ByteLength(JSON.stringify(value)) - 2
}

/** A channel id of at most `MAX_CHANNEL_ID_BYTES` bytes. */
function isChannelId(value: unknown): value is string {
  return typeof value === 'string' && jsonBytes(value) <= MAX_CHANNEL_ID_BYTES
}

/** An id Telefunc issues, a session's, at most the length the cap counts it at. */
function isIssuedId(value: unknown): value is string {
  return typeof value === 'string' && value.length > 0 && jsonBytes(value) <= ISSUED_ID_BYTES
}

function parsePreparePayload(value: unknown): PreparePayload {
  const { sessionId, attempt } = asObject(value)
  assertProtocol(isIssuedId(sessionId), 'PREPARE sessionId')
  assertProtocol(isUint(attempt, MAX_U32), 'PREPARE attempt')
  return { sessionId, attempt }
}

function parseLeavePayload(value: unknown): LeavePayload {
  const { sessionId, attempt } = asObject(value)
  assertProtocol(isIssuedId(sessionId), 'leave sessionId')
  assertProtocol(isUint(attempt, MAX_U32), 'leave attempt')
  return { sessionId, attempt }
}

/** Checks the open list JSON.parse built, where it stands: no entry is copied. */
function assertOpenList(open: unknown): asserts open is ReconcileOpenEntry[] {
  assertProtocol(Array.isArray(open), 'open list')
  assertProtocol(open.length <= MAX_CHANNELS_PER_CONNECTION, 'open list over entry cap')
  const indexes = new Set<number>()
  const ids = new Set<string>()
  for (const rawEntry of open) {
    const entry = asObject(rawEntry)
    // A page holds one end of a channel, at one index.
    assertProtocol(isChannelId(entry.id) && !ids.has(entry.id), 'open entry id')
    ids.add(entry.id)
    // `ix` is truncated to u16 by the header writer, so a wider one would alias onto another channel.
    assertProtocol(isUint(entry.ix, 0xffff) && !indexes.has(entry.ix), 'open entry ix')
    indexes.add(entry.ix)
    assertProtocol(isUint(entry.lastSeq, MAX_LAST_SEQ), 'open entry lastSeq')
    assertProtocol(entry.initial === undefined || entry.initial === true, 'open entry initial')
    assertProtocol(entry.want === undefined || isWant(entry.want), 'open entry want')
  }
}

function isCallWant(value: unknown): value is CallWant {
  return isWant(value) && hasProp(value, 'channel', 'string')
}

function isWant(value: unknown): value is Want {
  return (
    hasProp(value, 'version', 'number') &&
    isUint(value.version, MAX_U32) &&
    hasProp(value, 'text', 'boolean') &&
    hasProp(value, 'binary', 'boolean')
  )
}

function assertReconcilePayload(value: unknown): asserts value is ReconcilePayload {
  const payload = asObject(value)
  assertOpenList(payload.open)
  assertProtocol(isIssuedId(payload.sessionId), 'RECONCILE sessionId')
  assertProtocol(payload.attempt === undefined || isUint(payload.attempt, MAX_U32), 'RECONCILE attempt')
  if (payload.released === undefined) return
  assertProtocol(Array.isArray(payload.released), 'RECONCILE released')
  assertProtocol(payload.released.length <= MAX_CHANNELS_PER_CONNECTION, 'RECONCILE released over entry cap')
  for (const ix of payload.released) assertProtocol(isUint(ix, 0xffff), 'RECONCILE released ix')
}

/** The RECONCILE JSON.parse built, checked where it stands. */
function parseReconcilePayload(value: unknown): ReconcilePayload {
  assertReconcilePayload(value)
  return value
}
