export { pairPublishes }
export type { ReceivedFrame }

import { TAG } from '../../wire/tags.js'
import { assert } from '../../../utils/assert.js'
import type { DecodedFrame } from '../../wire/frame.js'

type ReceivedFrame<F extends DecodedFrame = DecodedFrame> = F & { readonly lossy?: true }

/** The server encodes a publish's body once and sends that same body to every subscriber, each behind a small
 *  `PUBLISH_TO` frame naming that subscriber's channel and seq. One per wire, this puts that channel and seq onto the
 *  body that follows and returns null for the `PUBLISH_TO`, so the rest of the client sees an ordinary publish. A
 *  channel's lossy send comes behind one too, with its own index and seq, and is marked `lossy`. If the wire dies
 *  between the two frames, the `PUBLISH_TO` is dropped with it; the channel's seq hasn't moved, so the reconnect's
 *  replay sends both again. A frame that came in routed PIECEs has their route, `routed`, in place of a `PUBLISH_TO`. */
function pairPublishes(): (
  frame: DecodedFrame,
  routed?: { index: number; seq: number } | null,
) => ReceivedFrame | null {
  let head: { index: number; seq: number } | null = null
  return (frame, routed = null) => {
    if (routed !== null) head = routed
    if (frame.tag === TAG.PUBLISH_TO) {
      head = frame
      return null
    }
    if (frame.tag === TAG.PUBLISH || frame.tag === TAG.PUBLISH_BINARY) {
      assert(head)
      const { index, seq } = head
      head = null
      return { ...frame, index, seq }
    }
    if (
      head !== null &&
      (frame.tag === TAG.TEXT || frame.tag === TAG.BINARY) &&
      frame.index === head.index &&
      frame.seq === head.seq
    ) {
      head = null
      return { ...frame, lossy: true }
    }
    return frame
  }
}
