import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { CHANNEL_TRANSPORT } from '../../constants.js'
import { decode, encode, type ChannelFrame } from '../../wire/frame.js'
import { TAG } from '../../wire/tags.js'
import { END_CAUSE } from '../endCause.js'
import { ClientBroadcast } from './ClientBroadcast.js'
import { ClientConnection } from './ClientConnection.js'
import { Session } from './Session.js'

describe('a broadcast whose wire is stalled', () => {
  /** An SSE downstream that never sends a byte: the RECONCILED that would open sends never comes. */
  const stalledFetch: typeof fetch = async () =>
    new Response(new ReadableStream({ start() {} }), { status: 200, headers: { 'Content-Type': 'text/event-stream' } })

  beforeEach(() => {
    vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout', 'setInterval', 'clearInterval', 'Date', 'performance'] })
    vi.stubGlobal('fetch', stalledFetch)
  })

  afterEach(() => {
    vi.clearAllTimers()
    vi.unstubAllGlobals()
    vi.restoreAllMocks()
    vi.useRealTimers()
  })

  it("hands its listeners what was published, and Room's local ones the payload", () => {
    const page = new ClientBroadcast(channelOptions())
    const text: unknown[] = []
    const bytes: number[][] = []
    const payloads: number[][] = []
    page.subscribe((data) => {
      text.push(data)
    })
    page.subscribeBinary((data) => {
      bytes.push([...data])
    })
    page._subscribeLocal('binary', (data) => payloads.push([...data]))
    const info = { seq: 1, timestamp: 1 }

    page._dispatchFrame(received(encode.publish('\n"lossy"', info)))
    page._dispatchFrame(received(encode.publish('"plain"', info)))
    page._dispatchFrame(received(encode.publishBinary(new Uint8Array([0xfe, 9]), info)))
    page._dispatchFrame(received(encode.publishBinary(new Uint8Array([8]), info)))

    expect(text).toEqual(['lossy', 'plain'])
    expect(bytes).toEqual([[9], [8]])
    expect(payloads).toEqual([[0xfe, 9], [8]])
  })

  describe("a page's broadcast `close()` resolves with its outcome", () => {
    it('when the server never acknowledges it: the timeout, once it passes', async () => {
      const page = new ClientBroadcast(channelOptions())
      const closing = page.close({ timeout: 10 })
      await vi.advanceTimersByTimeAsync(10)
      await expect(closing).resolves.toMatchObject({ message: 'Channel close timed out' })
    })

    it('when an `onClose()` callback throws, and when the promise one returns rejects, each reported', async () => {
      const reported = vi.spyOn(console, 'error').mockImplementation(() => {})
      const page = new ClientBroadcast(channelOptions())
      page.onClose(() => {
        throw new Error('thrown')
      })
      page.onClose(() => Promise.reject(new Error('rejected')))
      const closing = page.close({ timeout: 10 })
      await vi.advanceTimersByTimeAsync(10)
      await expect(closing).resolves.toMatchObject({ message: 'Channel close timed out' })
      expect(reported.mock.calls.map(([, err]) => String(err))).toEqual(['Error: thrown', 'Error: rejected'])
    })

    it('when the server asked to close it first, or it ended before', async () => {
      const asked = new ClientBroadcast(channelOptions())
      asked._dispatchFrame(received(encode.close(0, 10, 1)))
      const closing = asked.close({ timeout: 10 })
      // The server decides: its deadline passes, and its ERROR ends the page's end.
      setTimeout(() => asked._onEnded(END_CAUSE.closeTimedOut.error()), 10)
      await vi.advanceTimersByTimeAsync(10)
      await expect(closing).resolves.toMatchObject({ message: 'Channel close timed out' })

      const ended = new ClientBroadcast(channelOptions())
      ended.abort('gone')
      await expect(ended.close()).resolves.toBe(await ended.closed)
    })
  })

  // Room's page declares a want's parts at each change: 4,096 track subscriptions in one loop would build and send 4,096
  // wants, each with every track subscribed so far.
  it('parts changed 4,096 times in one task are one want, read once, which a call made after them carries', () => {
    const telefuncUrl = `http://test.local/${crypto.randomUUID()}/_telefunc`
    const options = channelOptions(telefuncUrl)
    const page = new ClientBroadcast(options)
    const tracks: string[] = []
    let reads = 0
    for (let i = 0; i < 4_096; i++) {
      tracks.push(`x${i}`)
      page._setWantParts(() => {
        reads++
        return { tracks: [...tracks] }
      })
    }
    expect(ClientConnection.unconfirmedWants(options.connection.session)).toEqual([
      { channel: page.id, version: 1, text: false, binary: false, parts: { tracks } },
    ])
    expect(reads).toBe(1)
    page.abort()
  })

  // A publish made right after a change of the parts reaches the server after the want that declares it.
  it('parts changed in a task are declared before a publish made after them in that task', () => {
    const page = new ClientBroadcast(channelOptions(`http://test.local/${crypto.randomUUID()}/_telefunc`))
    page._setWantParts(() => ({ tracks: ['x'] }))
    page.publish('after').catch(() => {})
    expect(page._attach.unconfirmedWant).toEqual({ version: 1, text: false, binary: false, parts: { tracks: ['x'] } })
    page.abort()
  })

  function channelOptions(telefuncUrl = 'http://test.local/_telefunc') {
    return {
      channelId: crypto.randomUUID(),
      key: 'k',
      connection: {
        transports: [CHANNEL_TRANSPORT.SSE],
        telefuncUrl,
        connectionKey: crypto.randomUUID(),
        session: new Session(true),
        fetchImpl: globalThis.fetch,
      },
    }
  }

  /** `frame` as the page's connection hands it to its channel. */
  function received(frame: Uint8Array<ArrayBuffer>): ChannelFrame {
    const decoded = decode(frame)
    if (!('index' in decoded)) throw new Error('Not a channel frame')
    return decoded
  }
})
