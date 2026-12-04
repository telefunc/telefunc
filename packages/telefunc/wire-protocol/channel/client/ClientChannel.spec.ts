import { afterEach, expect, test, vi } from 'vitest'
import { ClientChannel } from './ClientChannel.js'
import { ClientBroadcast } from './ClientBroadcast.js'
import { ChannelClosedError } from '../channelErrors.js'
import { HEADER } from '../../wire/header.js'

afterEach(() => {
  vi.unstubAllGlobals()
})

/** The options of a page channel whose server never answers: what it sends waits for a wire. */
function silentServer() {
  vi.stubGlobal('fetch', () => new Promise<never>(() => {}))
  return {
    channelId: crypto.randomUUID(),
    key: 'room',
    connection: {
      telefuncUrl: 'http://test.local/_telefunc',
      transports: ['sse' as const],
      connectionKey: crypto.randomUUID(),
    },
  }
}

/** A value whose serialization aborts `channel`, as an app's getter may. */
const abortingValue = (channel: { abort(): void }) => ({
  get text() {
    channel.abort()
    return 'value'
  },
})

const settledSoon = <T>(promise: Promise<T>) =>
  Promise.race([promise, new Promise((_, reject) => setTimeout(() => reject(new Error('still pending')), 500))])

test('an acknowledged send whose value aborts the channel as it serializes rejects, as nothing answers it', async () => {
  const channel = new ClientChannel(silentServer())
  const sent = channel.send(abortingValue(channel), { ack: true })
  await expect(settledSoon(sent)).rejects.toThrow(ChannelClosedError)
})

test('a publish whose value aborts the broadcast as it serializes rejects, as nothing answers it', async () => {
  const broadcast = new ClientBroadcast(silentServer())
  const published = broadcast.publish(abortingValue(broadcast))
  await expect(settledSoon(published)).rejects.toThrow(ChannelClosedError)
})

test("a page on SSE alone refuses a frame past the server's limit, as the server would end its wire", () => {
  // Cloudflare's limit on one message.
  const limit = 33_554_432
  const channel = new ClientChannel({ ...silentServer(), maxFrameBytes: limit })
  const tooLarge = new Uint8Array(limit - HEADER + 1)
  const refusal = `the server accepts ${limit} at most`
  expect(() => channel.sendBinary(tooLarge)).toThrow(refusal)
  expect(() => channel.sendBinary(tooLarge, { lossy: true })).toThrow(refusal)
  const fitting = new Uint8Array(limit - HEADER)
  expect(() => channel.sendBinary(fitting, { lossy: true })).not.toThrow()
  expect(() => channel.sendBinary(tooLarge, { lossy: true })).toThrow(refusal)
  expect(() => channel.sendBinary(fitting)).not.toThrow()
})
