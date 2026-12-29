export { decodeLaneFrame, decodeRetainedFrame, decodeKeptOrdering }

import type { OrderingInfo } from 'telefunc/__internal'
import { isOrdering } from 'telefunc/__internal'
import { REDIS_DELIVERY_FENCE_BYTE, REDIS_DELIVERY_FENCE_TOKEN_LENGTH } from './commands.js'
import { assert } from './assert.js'
import type { LaneFrame, LaneRoute } from './LaneHistory.js'
import { decodeMessageId, MESSAGE_ID_BYTES, type MessageId } from './messageId.js'

// The ordering frame, as commands.ts's Lua writes it:
// `[seq_hi][seq_lo][ts_hi][ts_lo]`, u32 big-endian words, then the commit's id and its
// predecessor's on its lane, then the payload.
const ID_AT = 16
const PREV_AT = ID_AT + MESSAGE_ID_BYTES
const ORDERING_FRAME_HEADER_BYTES = PREV_AT + MESSAGE_ID_BYTES
const WORD_RANGE = 0x1_0000_0000

/**
 * A frame as a channel delivers it: its commit's fence token after the fence byte, if
 * armed; its lane key, u16 big-endian length first, on a fan-in channel; its place, u64
 * big-endian, where the source's kinds share one seq; then the ordering frame. Null where
 * it isn't in that form: any Redis client can publish to a channel.
 */
function decodeLaneFrame(
  message: Buffer,
  frames: { fanIn: boolean; placed: boolean },
  via: LaneRoute,
): LaneFrame | null {
  const { fanIn, placed } = frames
  let at = 0
  let token: string | null = null
  if (message[0] === REDIS_DELIVERY_FENCE_BYTE) {
    at = 1 + REDIS_DELIVERY_FENCE_TOKEN_LENGTH
    token = message.toString('latin1', 1, at)
  }
  let lane = ''
  if (fanIn) {
    if (message.byteLength < at + 2) return null
    const end = at + 2 + message.readUInt16BE(at)
    if (end > message.byteLength) return null
    lane = message.toString('latin1', at + 2, end)
    at = end
  }
  let place = 0
  if (placed) {
    if (message.byteLength < at + 8) return null
    place = Number(message.readBigUInt64BE(at))
    at += 8
  }
  const info = orderingAt(message, at)
  if (info === null) return null
  const id = decodeMessageId(message, at + ID_AT)
  if (!placed) place = info.seq
  if (id.count === 0 || !Number.isSafeInteger(place) || place < 1) return null
  return {
    lane,
    place,
    id,
    prev: decodeMessageId(message, at + PREV_AT),
    payload: message.subarray(at + ORDERING_FRAME_HEADER_BYTES),
    info,
    token,
    via,
    reread: false,
  }
}

/** A retained frame, the ordering frame a lane's last retained commit
 *  wrote, or null where it isn't one. */
function decodeRetainedFrame(frame: Buffer): { payload: Uint8Array; info: OrderingInfo } | null {
  const info = orderingAt(frame, 0)
  if (info === null || decodeMessageId(frame, ID_AT).count === 0) return null
  return { payload: frame.subarray(ORDERING_FRAME_HEADER_BYTES), info }
}

/** A kept message's id and ordering, from its ordering frame without the payload. */
function decodeKeptOrdering(header: Buffer): { id: MessageId; info: OrderingInfo } {
  const info = orderingAt(header, 0)
  assert(info !== null, 'A message Redis keeps is not in the form Telefunc publishes')
  return { id: decodeMessageId(header, ID_AT), info }
}

/** The ordering of the ordering frame at `at`, or null where the frame is too short for
 *  one, or its ordering isn't one Telefunc's scripts write. */
function orderingAt(message: Buffer, at: number): OrderingInfo | null {
  if (message.byteLength < at + ORDERING_FRAME_HEADER_BYTES) return null
  const info = {
    seq: message.readUInt32BE(at) * WORD_RANGE + message.readUInt32BE(at + 4),
    timestamp: message.readUInt32BE(at + 8) * WORD_RANGE + message.readUInt32BE(at + 12),
  }
  if (!isOrdering(info)) return null
  return info
}
