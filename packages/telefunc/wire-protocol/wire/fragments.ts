export { Fragments, PIECE_HEADER_BYTES, pieceRoute, sliceBytes }
export type { Assembled, PieceRoute }

import { WIRE_MAX_RAW_FRAME_BYTES, WIRE_PIECE_MAX_BYTES, WIRE_PIECE_MIN_BYTES } from '../constants.js'
import { PIECE_KIND, encode, type DecodedFrame, type PieceKind } from './frame.js'
import { HEADER, SEQ_OFFSET, readTag, readU16, readU32 } from './header.js'
import { WIRE_MAX_CTRL_FRAME_BYTES } from './payloads.js'
import { TAG, isPublishBody, isSequencedTag, isWireCtrlTag } from './tags.js'
import { assertProtocol } from './protocolViolation.js'

// A frame too large for one write turn goes in PIECEs, each a whole record of its carrier: a WebSocket message, an SSE
// event, an upload record. Between two of them the wire's control frames, and other channels' turns, go. A channel has
// at most one frame in pieces each way, and the wire one of its own, so a receiver holds at most one partial per
// channel. Its PIECEs name what the frame is: the channel's (its ix and seq), a route and the frame it is for (a
// broadcast's body, or a lossy send, as a PUBLISH_TO names it), or the wire's.

/** The bytes a PIECE adds ahead of what it carries. */
const PIECE_HEADER_BYTES = encode.piece(0, 0, PIECE_KIND.CHANNEL, 0).byteLength

/** What a PIECE says of its frame: its kind, and its channel and seq, or the route a PUBLISH_TO would have named. */
type PieceRoute = { kind: PieceKind; route: number; routeSeq: number }

/** The PIECE route of `frame`, behind the PUBLISH_TO `head` if a route names it. */
function pieceRoute(frame: Uint8Array, head: { index: number; seq: number } | null): PieceRoute {
  if (head !== null) return { kind: PIECE_KIND.ROUTED, route: head.index, routeSeq: head.seq }
  const tag = readTag(frame)
  if (isWireCtrlTag(tag)) return { kind: PIECE_KIND.CONTROL, route: 0, routeSeq: 0 }
  return { kind: PIECE_KIND.CHANNEL, route: readU16(frame, 1), routeSeq: readU32(frame, SEQ_OFFSET) }
}

/** The bytes of the next piece of a frame with `rest` bytes left, where a turn allows `room`: all of the rest where it
 *  fits, else as much as fits but no less than what a piece is worth, and never more than a piece may carry, so each
 *  arrives within a ping deadline on the slowest link a wire is kept on. 0: the frame waits. */
function sliceBytes(rest: number, room: number): number {
  const most = Math.min(room, WIRE_PIECE_MAX_BYTES)
  if (rest <= most) return rest
  return most >= WIRE_PIECE_MIN_BYTES ? Math.floor(most) : 0
}

/** A frame put back together, with the route a PUBLISH_TO would have named, if routed. */
type Assembled = { frame: Uint8Array<ArrayBuffer>; head: { index: number; seq: number } | null }

/** A frame being put together, in one buffer that grows as its pieces arrive, so it holds only what arrived. */
type Slot = PieceRoute & { total: number; frame: Uint8Array<ArrayBuffer>; received: number }

/** The wire's own slot: channel ixs are u16. */
const CONTROL_SLOT = -1

/** Puts the frames that come in PIECEs back together: one slot per channel and one of the wire's. */
class Fragments {
  private readonly slots = new Map<number, Slot>()
  /** The bytes held of frames not yet whole. */
  held = 0

  /** Takes a PIECE and its `bytes`; returns the frame once its last piece arrived. */
  add(piece: Extract<DecodedFrame, { tag: typeof TAG.PIECE }>, bytes: Uint8Array): Assembled | null {
    const { kind, route, routeSeq, total } = piece
    assertProtocol(bytes.byteLength > 0, 'empty PIECE')
    const key = kind === PIECE_KIND.CONTROL ? CONTROL_SLOT : route
    let slot = this.slots.get(key)
    if (slot === undefined) {
      checkFirst(piece, bytes)
      slot = { kind, route, routeSeq, total, frame: new Uint8Array(0), received: 0 }
      this.slots.set(key, slot)
    } else {
      assertProtocol(
        slot.kind === kind && slot.route === route && slot.routeSeq === routeSeq && slot.total === total,
        'PIECE not of the frame in pieces',
      )
    }
    assertProtocol(bytes.byteLength <= slot.total - slot.received, 'PIECE past its frame')
    if (slot.received + bytes.byteLength > slot.frame.byteLength) {
      const grown = new Uint8Array(
        Math.min(total, Math.max(2 * slot.frame.byteLength, slot.received + bytes.byteLength)),
      )
      grown.set(slot.frame.subarray(0, slot.received))
      this.held += grown.byteLength - slot.frame.byteLength
      slot.frame = grown
    }
    slot.frame.set(bytes, slot.received)
    slot.received += bytes.byteLength
    if (slot.received < total) return null
    this.slots.delete(key)
    this.held -= slot.frame.byteLength
    const head = kind === PIECE_KIND.ROUTED ? { index: route, seq: routeSeq } : null
    return { frame: slot.frame, head }
  }

  /** The tag of a frame not yet whole on channel `ix`'s slot, or the wire's with none. */
  heldTag(ix?: number): number | undefined {
    return this.slots.get(ix ?? CONTROL_SLOT)?.frame[0]
  }

  /** The wire went: what was not yet whole goes, and its replay sends it whole again. */
  clear(): void {
    this.slots.clear()
    this.held = 0
  }
}

/** A frame's first piece carries its header: its kind and route must name it, and it must fit its cap. */
function checkFirst({ kind, route, routeSeq, total }: PieceRoute & { total: number }, bytes: Uint8Array): void {
  assertProtocol(bytes.byteLength >= HEADER, 'first PIECE without its header')
  const tag = readTag(bytes)
  const index = readU16(bytes, 1)
  const seq = readU32(bytes, SEQ_OFFSET)
  if (kind === PIECE_KIND.CONTROL) {
    assertProtocol(total <= WIRE_MAX_CTRL_FRAME_BYTES, 'PIECE of a control frame over the cap')
    assertProtocol(
      route === 0 && routeSeq === 0 && isWireCtrlTag(tag) && tag !== TAG.PIECE,
      'PIECE of no control frame',
    )
    return
  }
  assertProtocol(total <= WIRE_MAX_RAW_FRAME_BYTES, 'PIECE of a frame over the cap')
  if (kind === PIECE_KIND.ROUTED) {
    const lossy = (tag === TAG.TEXT || tag === TAG.BINARY) && index === route && seq === routeSeq
    assertProtocol(lossy || (isPublishBody(tag) && index === 0 && seq === 0), 'routed PIECE of no routed frame')
    return
  }
  assertProtocol(!isWireCtrlTag(tag) && !isPublishBody(tag) && index === route, 'PIECE of another channel')
  assertProtocol(!isSequencedTag(tag) || seq === routeSeq, 'PIECE of another seq')
}
