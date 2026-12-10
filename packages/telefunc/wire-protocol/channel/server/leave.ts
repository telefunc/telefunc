export { handleChannelLeaveRequest }

import type { Readable } from 'node:stream'
import { unrefTimer } from '../../../utils/unrefTimer.js'
import { STATUS_CODE_WIRE_VERSION } from '../../constants.js'
import { WIRE_VERSION_REFUSAL, type Refusal } from '../../refusal.js'
import { concatAll } from '../../wire/envelope.js'
import { FrameReader } from '../../wire/FrameReader.js'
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
    const body = await readToEnd(reader, LEAVE_MAX_BYTES)
    if (body === null) return refuse(UNREADABLE_LEAVE)
    const { sessionId, attempt } = parseLeavePayload(parseJsonPayload(body))
    mux.leave(sessionId, attempt)
    return okResponse()
  } catch (err) {
    if (err instanceof ProtocolViolationError) return refuse(UNREADABLE_LEAVE)
    throw err
  } finally {
    clearTimeout(deadline)
    reader.letGo()
  }
}

/** The body to its end, or null where it is over `maxBytes` or stops short of its end. */
async function readToEnd(reader: FrameReader, maxBytes: number): Promise<Uint8Array<ArrayBuffer> | null> {
  const chunks: Uint8Array<ArrayBuffer>[] = []
  let bytes = 0
  for (let chunk = await reader.pullBytes(); chunk !== null; chunk = await reader.pullBytes()) {
    bytes += chunk.byteLength
    if (bytes > maxBytes) return null
    chunks.push(chunk)
  }
  return reader.truncation().by === 'body' ? concatAll(chunks) : null
}
