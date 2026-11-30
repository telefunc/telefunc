export { decodeChannelFrame, parseString }

import { parse } from '@brillout/json-serializer/parse'
import { decode, type ChannelFrame } from './frame.js'
import { isWireCtrlTag } from './tags.js'

/** `frame` decoded, which a test expects to be a channel's. */
function decodeChannelFrame(frame: Uint8Array): ChannelFrame {
  const decoded = decode(frame)
  if (isWireCtrlTag(decoded.tag)) throw new Error(`Expected a channel's frame, got tag ${decoded.tag}`)
  return decoded as ChannelFrame
}

/** `text` parsed, which a test expects to be a string. */
function parseString(text: string): string {
  const value = parse(text)
  if (typeof value !== 'string') throw new Error(`Expected a string, got ${text}`)
  return value
}
