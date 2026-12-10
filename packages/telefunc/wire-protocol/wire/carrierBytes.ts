export { countsFrontier, eventBytes, eventFrameBytes, recordBytes }

import { COUNTS_FRONTIER, TAG } from './tags.js'
import { HEADER, readTag } from './header.js'

// Both ends count a direction's bytes the same way: what each record costs on its carrier, less the feedback that
// says what arrived, which would otherwise count itself forever. A WebSocket record costs its frame's bytes, without
// the LENGTH a message puts ahead of it; an SSE event `eventBytes`; an upload record `recordBytes`.

/** Whether `frame` counts toward the bytes a receipt says were read (`COUNTS_FRONTIER`), a bare PING or PONG not: such
 *  a frame still takes its time on the wire, but nothing waits for a receipt of it. */
function countsFrontier(frame: Uint8Array): boolean {
  const tag = readTag(frame)
  if (!(COUNTS_FRONTIER[tag] ?? true)) return false
  return !((tag === TAG.PING || tag === TAG.PONG) && frame.byteLength === HEADER)
}

/** An SSE event's bytes for a record of `bytes`, base64url unpadded. */
function eventBytes(bytes: number): number {
  return 8 + Math.ceil((4 * bytes) / 3)
}

/** The most bytes of a record an SSE event of `size` carries: `eventBytes`' inverse. */
function eventFrameBytes(size: number): number {
  return Math.max(0, Math.floor((3 * (size - 8)) / 4))
}

/** An upload record's bytes for a frame of `bytes`, its u32 length ahead of it. */
function recordBytes(bytes: number): number {
  return 4 + bytes
}
