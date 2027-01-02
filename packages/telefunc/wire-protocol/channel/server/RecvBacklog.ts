export { RecvBacklog }

import {
  CREDIT_MSG_WINDOW_MAX,
  CREDIT_WINDOW_MAX_BYTES,
  WIRE_RECV_BACKLOG_BASE_BYTES,
  WIRE_RECV_BACKLOG_BASE_FRAMES,
} from '../../constants.js'
import { channelOf } from '../../wire/frame.js'
import type { AwaitedChannels } from './AwaitedChannels.js'
import type { ChannelHandle } from './SessionRegistry.js'
import { assert } from '../../../utils/assert.js'

/** Bytes and frames a wire has received and has yet to handle, in all and of each channel, by its index. It takes a
 *  base for any wire, and one channel's window more for each channel of the wire's session. */
class RecvBacklog {
  private bytes = 0
  private frames = 0
  private readonly byIx = new Map<number, { bytes: number; frames: number }>()

  /** Counts `bytes` and `frames` more of channel `ix`, or of none; negative ones are handled. A channel is kept while
   *  it has frames unhandled, and none goes below none. */
  add(ix: number | undefined, bytes: number, frames: number): void {
    this.bytes += bytes
    this.frames += frames
    if (ix === undefined) return
    const channel = this.byIx.get(ix)
    if (channel === undefined) {
      assert(frames > 0)
      this.byIx.set(ix, { bytes, frames })
      return
    }
    channel.bytes += bytes
    channel.frames += frames
    assert(channel.frames >= 0)
    if (channel.frames === 0) this.byIx.delete(ix)
  }

  /** Whether a frame of `bytes` stays within the base. */
  withinBase(bytes: number): boolean {
    return this.bytes + bytes <= WIRE_RECV_BACKLOG_BASE_BYTES && this.frames < WIRE_RECV_BACKLOG_BASE_FRAMES
  }

  /** What `rawFrame`, past the base, overflows: null where the windows of the session's `channels` take it, else the
   *  channel of the session, held or awaited, with the most unhandled past one channel's window, counting the frame, in
   *  bytes where they are over, else in frames; `'session'` where no channel is past it. */
  overflowing(
    rawFrame: Uint8Array,
    channels: ReadonlyMap<number, ChannelHandle> | undefined,
    awaited: AwaitedChannels,
  ): number | 'session' | null {
    const count = channels?.size ?? 0
    const bytesOver = this.bytes + rawFrame.byteLength > WIRE_RECV_BACKLOG_BASE_BYTES + count * CREDIT_WINDOW_MAX_BYTES
    if (!bytesOver && this.frames < WIRE_RECV_BACKLOG_BASE_FRAMES + count * CREDIT_MSG_WINDOW_MAX) return null
    const axis = bytesOver ? 'bytes' : 'frames'
    const incoming = channelOf(rawFrame)
    const more = axis === 'bytes' ? rawFrame.byteLength : 1
    let most = axis === 'bytes' ? CREDIT_WINDOW_MAX_BYTES : CREDIT_MSG_WINDOW_MAX
    let flooding: number | 'session' = 'session'
    for (const [ix, channel] of this.byIx) {
      const held = channel[axis] + (ix === incoming ? more : 0)
      if (held > most && (channels?.has(ix) || awaited.get(ix) !== undefined)) {
        most = held
        flooding = ix
      }
    }
    return flooding
  }
}
