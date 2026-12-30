export { handleChannelLeaveRequest }

import type { Readable } from 'node:stream'
import { unrefTimer } from '../../../utils/unrefTimer.js'
import { STATUS_CODE_WIRE_VERSION } from '../../constants.js'
import { WIRE_VERSION_REFUSAL, type Refusal } from '../../refusal.js'
import { FrameReader, OversizeFrameError, StreamTruncatedError } from '../../wire/FrameReader.js'
import { LEAVE_MAX_BYTES, parseJsonPayload, parseLeavePayload } from '../../wire/payloads.js'
import { ProtocolViolationError } from '../../wire/protocolViolation.js'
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
    mux.leave(sessionId, attempt)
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
    // Node lets go of a request at its body's end, and a proxy can send the requests of many pages on one connection.
    readable?.resume()
  }
}
