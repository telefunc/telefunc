export { SocketMessages }

import { WIRE_GATHER_BYTES } from '../constants.js'
import type { PieceSocket } from '../flowControl/pieces.js'
import { lengthBytes, writeMessageFrame } from './frame.js'
import { isPublishBody, isSequencedTag } from './tags.js'
import { readTag } from './header.js'
import { assert } from '../../utils/assert.js'

/** The frames a task gathered and the frames carried, handed to the socket in one message (the receiver splits it:
 *  `messageFrames`). A publish's body is the exception: every subscriber's wire sends that same body, so it goes alone
 *  in its own message, right behind its head, and no message copies it. */
class SocketMessages {
  private readonly socket: PieceSocket
  /** The bytes of the frames it holds, with the LENGTH ahead of each that needs one. */
  bytes = 0
  /** A gathered control frame makes the message ready to send before the next data frame. */
  gathered: 'none' | 'data' | 'atOnce' = 'none'
  /** The bytes of the LENGTH its last frame needs once another follows it. */
  lengthAhead = 0
  /** The largest message handed: a browser may count a message in full while sending it. */
  largest = 0
  /** Its first `frameCount` frames, in order. A null past them is a slot `clear` emptied, which nothing reads before it
   *  holds a frame again. */
  private readonly frames: (Uint8Array<ArrayBuffer> | null)[] = []
  private frameCount = 0
  /** How many of its first frames are counted as handed: carried frames a message handed at once takes along. */
  private given = 0
  /** The bytes of those. */
  private givenBytes = 0
  /** Counts a frame it holds as handed, after the LENGTH the frame before it needs: as the socket takes it. */
  private readonly give: (bytes: number, tag: number | undefined, length: number) => void
  private closed = false

  constructor(socket: PieceSocket, give: (bytes: number, tag: number | undefined, length: number) => void) {
    this.socket = socket
    this.give = give
  }

  /** Counts the frames it holds as handed, in order: they go to the socket now, or ride on a message that does. */
  commit(): void {
    if (this.given === this.frameCount) return
    // A blocked cut can carry frames into a later message, so resume counting where the last commit stopped.
    let length = 0
    for (let i = 0; i < this.frameCount; i++) {
      const frame = this.frames[i]
      assert(frame)
      const tag = frame[0]
      if (i >= this.given) this.give(frame.byteLength, tag, length)
      length = tag === undefined ? 0 : lengthBytes(tag)
    }
    this.given = this.frameCount
    this.givenBytes = this.bytes
  }

  /** The bytes of the frames it holds that aren't counted as handed yet. */
  get ungivenBytes(): number {
    return this.bytes - this.givenBytes
  }

  /** Drop matching frames that have not yet been counted as handed to the socket. */
  remove(drops: (frame: Uint8Array<ArrayBuffer>) => boolean): void {
    const kept: Uint8Array<ArrayBuffer>[] = []
    for (let i = 0; i < this.frameCount; i++) {
      const frame = this.frames[i]
      assert(frame)
      if (i < this.given || !drops(frame)) kept.push(frame)
    }
    if (kept.length === this.frameCount) return
    this.frames.length = 0
    this.frameCount = 0
    this.bytes = 0
    this.lengthAhead = 0
    for (const frame of kept) this.add(frame)
  }

  private clear(): void {
    // Keep the slots of an ordinary gathered message, but not its frames: the ledger let go of them once handed. A bigger
    // write releases even the slots.
    if (this.bytes > WIRE_GATHER_BYTES) this.frames.length = 0
    else for (let i = 0; i < this.frameCount; i++) this.frames[i] = null
    this.frameCount = 0
    this.given = 0
    this.givenBytes = 0
    this.bytes = 0
    this.lengthAhead = 0
    this.gathered = 'none'
  }

  /** Adds `frame`, which the task sent. */
  gather(frame: Uint8Array<ArrayBuffer>): void {
    const tag = readTag(frame)
    if (isPublishBody(tag)) {
      this.flush()
      this.add(frame)
      return this.flush()
    }
    if (!isSequencedTag(tag)) this.gathered = 'atOnce'
    else if (this.gathered === 'none') this.gathered = 'data'
    this.add(frame)
  }

  /** Adds a gathered or carried `frame`, after the LENGTH the frame before it now needs. */
  add(frame: Uint8Array<ArrayBuffer>): void {
    this.frames[this.frameCount++] = frame
    this.bytes += this.lengthAhead + frame.byteLength
    this.lengthAhead = lengthBytes(readTag(frame))
  }

  /** Hands the socket `message`, with the carried frames riding ahead of it in the same message. */
  hand(message: Uint8Array<ArrayBuffer>): void {
    // Once the socket closed, what it holds stays unhanded, as it does on `flush`.
    if (this.closed) return
    // Only carried frames ride a handed message, and their tags fix their bytes, so it needs no LENGTH ahead of it.
    assert(this.lengthAhead === 0 && this.given === this.frameCount)
    // The carried frames go ahead of a publish's body in a message of their own.
    if (isPublishBody(readTag(message))) this.flush()
    this.frames[this.frameCount++] = message
    this.given++
    this.bytes += message.byteLength
    this.givenBytes = this.bytes
    this.flush()
  }

  /** Hands the socket what it holds, in one message. */
  flush(): void {
    const n = this.frameCount
    if (n === 0 || this.closed) return
    this.commit()
    const first = this.frames[0]
    const message = n === 1 && first ? first : this.encodeMessage()
    this.clear()
    if (message.byteLength > this.largest) this.largest = message.byteLength
    this.socket.send(message)
  }

  private encodeMessage(): Uint8Array<ArrayBuffer> {
    const message = new Uint8Array(this.bytes)
    let at = 0
    for (let i = 0; i < this.frameCount; i++) {
      const frame = this.frames[i]
      assert(frame)
      at = writeMessageFrame(message, at, frame, i + 1 < this.frameCount)
    }
    return message
  }

  close(): void {
    this.closed = true
  }
}
