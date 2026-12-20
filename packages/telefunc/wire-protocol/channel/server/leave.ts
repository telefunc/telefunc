export { handleChannelLeaveRequest }

import type { Readable } from 'node:stream'
import { unrefTimer } from '../../../utils/unrefTimer.js'
import { STATUS_CODE_WIRE_VERSION } from '../../constants.js'
import { WIRE_VERSION_REFUSAL, type Refusal } from '../../refusal.js'
import { U32_SIZE } from '../../wire/envelope.js'
import { FrameReader, OversizeFrameError, StreamTruncatedError } from '../../wire/FrameReader.js'
import { decodeClientFrame, isSequencedFrame, type SequencedFrame } from '../../wire/frame.js'
import { LEAVE_FRAMES_MAX_BYTES, LEAVE_MAX_BYTES, parseJsonPayload, parseLeavePayload } from '../../wire/payloads.js'
import { ProtocolViolationError, assertProtocol } from '../../wire/protocolViolation.js'
import { namesWireVersion } from '../../wire/requestKind.js'
import { getChannelMux } from './ChannelMux.js'
import { okResponse, refuse, type ChannelHttpResponse } from './channelHttpResponse.js'

const UNREADABLE_LEAVE = {
  kind: 'route',
  reason: "The server can't read the page's leave.",
} as const satisfies Refusal

/** The page left for good, whatever transport its wire is: the server ends its session (`ChannelMux.leave`). */
async function handleChannelLeaveRequest(
  request: Request,
  readable: Readable | undefined,
): Promise<ChannelHttpResponse> {
  if (!namesWireVersion(request)) return refuse(WIRE_VERSION_REFUSAL, STATUS_CODE_WIRE_VERSION)
  const source = readable ?? request.body
  if (!source) return refuse(UNREADABLE_LEAVE)
  const mux = getChannelMux()
  const reader = new FrameReader(source)
  // A body that doesn't come within `connectTtl` is let go, as an SSE request's metadata is.
  const deadline = unrefTimer(setTimeout(() => reader.letGo(), mux.connectTtl))
  try {
    const raw = await reader.readFrame(LEAVE_MAX_BYTES)
    if (raw === null) return refuse(UNREADABLE_LEAVE)
    const { sessionId, attempt } = parseLeavePayload(parseJsonPayload(raw))
    mux.leave(sessionId, attempt, await readLeftFrames(reader, mux.maxFrameBytes))
    return okResponse()
  } catch (err) {
    if (
      err instanceof ProtocolViolationError ||
      err instanceof OversizeFrameError ||
      err instanceof StreamTruncatedError
    ) {
      return refuse(UNREADABLE_LEAVE)
    }
    throw err
  } finally {
    clearTimeout(deadline)
    reader.letGo()
  }
}

/** The frames after the leave: what the page's replay held, which holds only sequenced frames. */
async function readLeftFrames(reader: FrameReader, maxFrameBytes: number): Promise<SequencedFrame[]> {
  const frames: SequencedFrame[] = []
  let left = LEAVE_FRAMES_MAX_BYTES - U32_SIZE
  while (true) {
    const raw = await reader.readFrame(Math.min(maxFrameBytes, left))
    if (raw === null) return frames
    left -= raw.byteLength + U32_SIZE
    const frame = decodeClientFrame(raw)
    assertProtocol(isSequencedFrame(frame), 'unsequenced frame in a leave')
    frames.push(frame)
  }
}
