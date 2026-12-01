import { expect, test } from 'vitest'
import { ServerChannel } from '../channel/server/ServerChannel.js'
import { decode, encode, type ChannelFrame } from '../wire/frame.js'
import { ProtocolViolationError } from '../wire/protocolViolation.js'
import { PUMP_TAG } from './sendChunks.js'

/** A server reading a page's stream: the frames its channel gets, each at the page's next seq. */
function receiving() {
  const channel = new ServerChannel()
  const source = channel._receiveStream()
  let seq = 0
  const deliver = (frame: number[]) =>
    channel._dispatchFrame(decode(encode.binary(0, new Uint8Array(frame), ++seq)) as ChannelFrame)
  return { source, deliver }
}

test('a chunk takes its data without its tag', async () => {
  const { source, deliver } = receiving()
  deliver([PUMP_TAG.DATA, 1, 2])
  expect(await source.readNextChunk()).toEqual(new Uint8Array([1, 2]))
})

test.each([
  ['an unknown tag', [0x07, 1, 2]],
  ['no tag', []],
])("a frame of the stream's channel with %s is the page's protocol violation, never data", async (_, frame) => {
  const { source, deliver } = receiving()
  deliver(frame)
  await expect(source.readNextChunk()).rejects.toThrow(ProtocolViolationError)
})
