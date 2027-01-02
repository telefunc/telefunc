export { decodeLaneFrame, decodeRetainedFrame, decodeKeptOrdering }

import type { OrderingInfo } from 'telefunc/__internal'
import { isOrdering } from 'telefunc/__internal'
import { REDIS_DELIVERY_FENCE_BYTE, REDIS_DELIVERY_FENCE_TOKEN_LENGTH } from '../commands/commands.js'
import { assert } from '../assert.js'
import type { LaneFrame, LaneRoute } from './LaneHistory.js'
import { decodeMessageId, type MessageId } from './messageId.js'
import { WORD, ID_AT, PREV_AT, SIZE_AT, HEADER_BYTES } from './orderLayout.js'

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
    if (message.byteLength < at + WORD) return null
    place = Number(message.readBigUInt64BE(at))
    at += WORD
  }
  const header = headerAt(message, at)
  if (header === null) return null
  const { info, end } = header
  const id = decodeMessageId(message, at + ID_AT)
  if (!placed) place = info.seq
  if (id.count === 0 || !Number.isSafeInteger(place) || place < 1) return null
  return {
    lane,
    place,
    id,
    prev: decodeMessageId(message, at + PREV_AT),
    payload: message.subarray(end),
    info,
    token,
    via,
    reread: false,
  }
}

/** A retained frame, the ordering frame a lane's last retained commit
 *  wrote, or null where it isn't one. */
function decodeRetainedFrame(frame: Buffer): { payload: Uint8Array; info: OrderingInfo } | null {
  const header = headerAt(frame, 0)
  if (header === null || decodeMessageId(frame, ID_AT).count === 0) return null
  return { payload: frame.subarray(header.end), info: header.info }
}

/** A kept message's id and ordering, from its ordering frame without the payload. */
function decodeKeptOrdering(header: Buffer): { id: MessageId; info: OrderingInfo } {
  const ordering = headerAt(header, 0)
  assert(ordering !== null, 'A message Redis keeps is not in the form Telefunc publishes')
  return { id: decodeMessageId(header, ID_AT), info: ordering.info }
}

/** The header of the ordering frame at `at`, or null where the frame is too short for
 *  one, or its ordering isn't one Telefunc's scripts write. */
function headerAt(message: Buffer, at: number): { info: OrderingInfo; end: number } | null {
  const size = message[at + SIZE_AT]
  if (size === undefined || size < HEADER_BYTES || at + size > message.byteLength) return null
  const info = {
    seq: message.readUInt32BE(at) * WORD_RANGE + message.readUInt32BE(at + 4),
    timestamp: message.readUInt32BE(at + WORD) * WORD_RANGE + message.readUInt32BE(at + WORD + 4),
  }
  if (!isOrdering(info)) return null
  return { info, end: at + size }
}
