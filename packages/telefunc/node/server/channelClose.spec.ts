import { describe, expect, test, vi } from 'vitest'

import { setFlagsFromString } from 'node:v8'
import { runInNewContext } from 'node:vm'

import { ServerReplay } from '../../wire-protocol/channel/server/ServerReplay.js'
import { MemoryAccount } from '../../wire-protocol/channel/server/channelMemory.js'
import { ACK_STATUS, decode, encode, type AckResultStatus, type ChannelFrame } from '../../wire-protocol/wire/frame.js'
import { WIRE_ERROR_CODE, TAG } from '../../wire-protocol/wire/tags.js'
import { ProtocolViolationError } from '../../wire-protocol/wire/protocolViolation.js'
import { IndexedPeer } from '../../wire-protocol/channel/server/IndexedPeer.js'
import { ServerChannel } from '../../wire-protocol/channel/server/ServerChannel.js'
import { createDeferred } from '../../utils/createDeferred.js'
import { createRequestContext } from './context/requestContext.js'
import { carryChannel } from './runTelefunc/carryChannel.js'
import { ChannelCloseUnknownError } from '../../wire-protocol/channel/channelErrors.js'
import { TIMER_DELAY_MAX_MS } from '../../wire-protocol/constants.js'
import { reconnectWindow } from './serverConfig.js'
import { Ingress } from '../../wire-protocol/flowControl/PathEstimate.js'
import { getChannelMux } from '../../wire-protocol/channel/server/ChannelMux.js'

function createPeer(frames: Uint8Array[]) {
  return new IndexedPeer({
    sender: {
      sendPublish(index, seq, body) {
        this.send(encode.publishTo(index, seq))
        this.send(body)
      },
      send(frame) {
        frames.push(frame)
      },
      carry() {},
      bufferedAmount: () => 0,
      ingress: new Ingress({ sendReceipt() {} }),
      lossyTakes: () => true,
      lossyFallsBehind: () => false,
      wakeOnRoom() {},
      demand() {},
      terminate() {},
      waitingPublishes: () => 0,
      dropUngiven: () => 0,
      dropWaitingPublishes() {},
      dropWaitingFrom() {},
    },
    index: 7,
    replay: new ServerReplay(new MemoryAccount()),
  })
}

/** What the page sends `channel`, through the entry its mux hands frames to; each frame takes the page's next seq. The page
 *  has read all that `channel` sent it. */
function fromPage(channel: Pick<ServerChannel, '_dispatchFrame' | '_replayBuffer'>, frames: Uint8Array[]) {
  let seq = 0
  const lastRead = () => channel._replayBuffer?.seq ?? 0
  const dispatch = (frame: Uint8Array<ArrayBuffer>) => channel._dispatchFrame(decode(frame) as ChannelFrame)
  const askAck = (text: string) => {
    const ackedSeq = ++seq
    dispatch(encode.textAckReq(7, text, ackedSeq))
    return ackedSeq
  }
  return {
    ackRes(ackedSeq: number, result: string, status: AckResultStatus = ACK_STATUS.OK) {
      dispatch(encode.ackRes(7, ++seq, ackedSeq, result, status))
    },
    closeRequest(timeoutMs: number) {
      dispatch(encode.close(7, timeoutMs, ++seq))
    },
    closeAck() {
      dispatch(encode.closeAck(7, lastRead(), ++seq))
    },
    /** The page's side of the close is done; from the page that decides, the channel closed. */
    closeDone() {
      dispatch(encode.closeDone(7, lastRead(), ++seq))
    },
    closeTimedOut() {
      dispatch(encode.error(7, WIRE_ERROR_CODE.CLOSE_TIMED_OUT, ++seq))
    },
    /** Asks for an acknowledgement, without waiting for the answer. */
    askAck(text: string): void {
      askAck(text)
    },
    /** Resolves once the channel sent its answer. */
    async ackReq(text: string): Promise<void> {
      const ackedSeq = askAck(text)
      const isAnswer = (frame: Uint8Array) => {
        const decoded = decode(frame)
        return decoded.tag === TAG.ACK_RES && decoded.ackedSeq === ackedSeq
      }
      while (!frames.some(isAnswer)) await new Promise((resolve) => setTimeout(resolve, 1))
    },
  }
}

function expectCloseFrame(frame: Uint8Array) {
  const decoded = decode(frame)
  expect(decoded.tag).toBe(TAG.CLOSE)
  if (decoded.tag !== TAG.CLOSE) throw new Error('Expected CLOSE frame')
  return decoded
}

/** The tags of the frames the channel sent its page. */
function tagsOf(frames: Uint8Array[]): number[] {
  return frames.map((frame) => decode(frame).tag)
}

function expectCloseAckFrame(frame: Uint8Array) {
  const decoded = decode(frame)
  expect(decoded.tag).toBe(TAG.CLOSE_ACK)
  if (decoded.tag !== TAG.CLOSE_ACK) throw new Error('Expected CLOSE_ACK frame')
  expect(decoded.index).toBe(7)
}

// ── Self-initiated close ──

describe('self-initiated close', () => {
  test.each([ACK_STATUS.OK, ACK_STATUS.ABORT])('malformed ack status %s rejects its waiter', async (status) => {
    const channel = new ServerChannel<string, string>({ ack: true })
    const frames: Uint8Array[] = []
    channel._registerChannel(getChannelMux())
    channel._attachPeer(createPeer(frames), {})
    const page = fromPage(channel, frames)
    const pending = channel.send('hello', { ack: true })
    const frame = decode(frames[0]!)
    if (frame.tag !== TAG.TEXT_ACK_REQ) throw new Error('Expected TEXT_ACK_REQ')

    expect(() => page.ackRes(frame.seq, '{', status)).toThrow(ProtocolViolationError)

    await expect(pending).rejects.toBeInstanceOf(ProtocolViolationError)
  })

  test('close() resolves the timeout error when peer never acks', async () => {
    const channel = new ServerChannel<number, never>({ id: crypto.randomUUID() })
    const frames: Uint8Array[] = []

    channel._registerChannel(getChannelMux())
    channel._attachPeer(createPeer(frames), {})
    const closePromise = channel.close({ timeout: 10 })

    expect(channel.isClosed).toBe(true)
    expect(frames).toHaveLength(1)
    expectCloseFrame(frames[0]!)

    await expect(closePromise).resolves.toBeInstanceOf(Error)
    expect(tagsOf(frames)).toEqual([TAG.CLOSE, TAG.ERROR])
    expect(channel._phase).toBe('ended')
  })

  test('close() waits for inflight inbound ack before resolving', async () => {
    const channel = new ServerChannel<(v: string) => Promise<string>, never>({ id: crypto.randomUUID() })
    const frames: Uint8Array[] = []

    channel._registerChannel(getChannelMux())
    channel._attachPeer(createPeer(frames), {})
    const page = fromPage(channel, frames)
    const work = createDeferred<string>()
    channel.listen(() => work.promise)

    // Start inbound ack-req processing
    const inboundPending = page.ackReq('"work"')
    // Its deadline is past any run's: the close ends on the ack.
    const closePromise = channel.close({ timeout: 60_000 })

    expect(channel.isClosed).toBe(true)
    page.closeAck()

    // close() hasn't resolved yet — inflight inbound ack still in progress
    await new Promise((resolve) => setTimeout(resolve, 10))
    expect(channel._phase).not.toBe('ended')

    // Inbound work finishes → close resolves
    work.resolve('done')
    await expect(inboundPending).resolves.toBeUndefined()
    page.closeDone()
    await expect(closePromise).resolves.toBeNull()
    expect(channel._phase).toBe('ended')
  })

  test('close() waits for inflight outbound ack before resolving', async () => {
    const channel = new ServerChannel<never, (v: string) => string>({ ack: true, id: crypto.randomUUID() })
    const frames: Uint8Array[] = []

    channel._registerChannel(getChannelMux())
    channel._attachPeer(createPeer(frames), {})
    const page = fromPage(channel, frames)

    const sendPromise = channel.send('hello', { ack: true })
    const closePromise = channel.close({ timeout: 100 })

    expect(channel.isClosed).toBe(true)
    page.closeAck()

    // close() hasn't resolved yet — outbound ack still pending
    await new Promise((resolve) => setTimeout(resolve, 10))
    expect(channel._phase).not.toBe('ended')

    // Ack arrives → close resolves
    const ackReqFrame = decode(frames[0]!)
    if (ackReqFrame.tag !== TAG.TEXT_ACK_REQ) throw new Error('Expected TEXT_ACK_REQ')
    page.ackRes(ackReqFrame.seq, '"received"')
    page.closeDone()

    await expect(sendPromise).resolves.toBe('received')
    await expect(closePromise).resolves.toBeNull()
    expect(channel._phase).toBe('ended')
  })

  test('close() waits for async onClose callbacks before resolving', async () => {
    const channel = new ServerChannel<number, never>({ id: crypto.randomUUID() })
    const frames: Uint8Array[] = []
    let didFinishOnClose = false

    channel._registerChannel(getChannelMux())
    channel._attachPeer(createPeer(frames), {})
    const page = fromPage(channel, frames)
    channel.onClose(async () => {
      await new Promise((resolve) => setTimeout(resolve, 30))
      didFinishOnClose = true
    })

    const closePromise = channel.close({ timeout: 100 })
    expect(channel.isClosed).toBe(true)
    page.closeAck()
    page.closeDone()

    // close() hasn't resolved — async onClose still running
    await new Promise((resolve) => setTimeout(resolve, 10))
    expect(didFinishOnClose).toBe(false)
    expect(channel._phase).not.toBe('ended')

    await expect(closePromise).resolves.toBeNull()
    expect(didFinishOnClose).toBe(true)
    expect(channel._phase).toBe('ended')
  })

  test('buffered send flushes before close request on attachPeer', async () => {
    const channel = new ServerChannel<never, number>({ id: crypto.randomUUID() })
    const frames: Uint8Array[] = []

    channel.send(1)
    // No response carried it yet: it closes with no page to wait for.
    await expect(channel.close()).resolves.toBeNull()

    channel._registerChannel(getChannelMux())
    channel._attachPeer(createPeer(frames), {})
    await Promise.resolve()

    // The page that attaches later reads what was sent, then the close and its verdict.
    expect(tagsOf(frames)).toEqual([TAG.TEXT, TAG.CLOSE, TAG.CLOSE_DONE])
    const dataFrame = decode(frames[0]!)
    expect(dataFrame.tag).toBe(TAG.TEXT)
    if (dataFrame.tag !== TAG.TEXT) throw new Error('Expected TEXT frame')
    expect(dataFrame.text).toBe('1')
    expectCloseFrame(frames[1]!)
  })

  test('outbound ack that arrives after timeout rejects with close error', async () => {
    const channel = new ServerChannel<never, (v: string) => string>({ ack: true, id: crypto.randomUUID() })
    const frames: Uint8Array[] = []

    channel._registerChannel(getChannelMux())
    channel._attachPeer(createPeer(frames), {})
    const page = fromPage(channel, frames)

    const sendPromise = channel.send('hello', { ack: true })
    const sendOutcome = sendPromise.then(
      (value) => ({ status: 'fulfilled' as const, value }),
      (error) => ({ status: 'rejected' as const, error }),
    )
    channel.close({ timeout: 10 })

    // Timeout fires, shutdown happens, ack arrives too late
    await new Promise((resolve) => setTimeout(resolve, 20))

    const ackReqFrame = decode(frames[0]!)
    if (ackReqFrame.tag !== TAG.TEXT_ACK_REQ) throw new Error('Expected TEXT_ACK_REQ')
    page.ackRes(ackReqFrame.seq, '"received"')

    const result = await sendOutcome
    expect(result.status).toBe('rejected')
    if (result.status !== 'rejected') throw new Error('Expected rejection')
    expect(result.error).toBeInstanceOf(Error)
  })
})

// ── Peer-initiated close ──

describe('peer-initiated close', () => {
  test('isClosed=true, onClose, and close-ack all fire immediately', async () => {
    const channel = new ServerChannel<number, never>({ id: crypto.randomUUID() })
    const frames: Uint8Array[] = []
    let didFireClose = false
    let closeErr: Error | undefined | null = null

    channel._registerChannel(getChannelMux())
    channel._attachPeer(createPeer(frames), {})
    const page = fromPage(channel, frames)
    channel.onClose((err) => {
      didFireClose = true
      closeErr = err
    })

    page.closeRequest(100)

    // All synchronous: its stop, its cleanup, and with nothing to wait for, its side done.
    expect(channel.isClosed).toBe(true)
    expect(didFireClose).toBe(true)
    expect(closeErr).toBeNull()
    expect(tagsOf(frames)).toEqual([TAG.CLOSE_ACK, TAG.CLOSE_DONE])
    expectCloseAckFrame(frames[0]!)
    // The page decides: the server ends on its verdict.
    expect(channel._phase).not.toBe('ended')
    page.closeDone()
    await expect(channel.closed).resolves.toBeNull()
  })

  test('shutdown waits for inflight inbound ack', async () => {
    const channel = new ServerChannel<(v: string) => Promise<string>, never>({ id: crypto.randomUUID() })
    const frames: Uint8Array[] = []

    channel._registerChannel(getChannelMux())
    channel._attachPeer(createPeer(frames), {})
    const page = fromPage(channel, frames)
    const work = createDeferred<string>()
    channel.listen(() => work.promise)

    const pending = page.ackReq('"work"')
    // Its deadline is past any run's: the close ends on the ack.
    page.closeRequest(60_000)

    expect(channel.isClosed).toBe(true)

    // Not terminated yet — inflight work
    await new Promise((resolve) => setTimeout(resolve, 10))
    expect(channel._phase).not.toBe('ended')

    work.resolve('done')
    await expect(pending).resolves.toBeUndefined()
    await new Promise((resolve) => setTimeout(resolve, 0))
    expect(tagsOf(frames).slice(-2)).toEqual([TAG.ACK_RES, TAG.CLOSE_DONE])
    page.closeDone()
    expect(channel._phase).toBe('ended')
  })

  test('peer timeout cuts short long-running inflight work', async () => {
    const channel = new ServerChannel<(v: string) => Promise<string>, never>({ id: crypto.randomUUID() })
    const frames: Uint8Array[] = []

    channel._registerChannel(getChannelMux())
    channel._attachPeer(createPeer(frames), {})
    const page = fromPage(channel, frames)
    channel.listen(
      () =>
        new Promise<string>((resolve) => {
          setTimeout(() => resolve('done'), 50)
        }),
    )

    // The ended channel drops its answer: nothing waits for one.
    page.askAck('"work"')
    page.closeRequest(10)

    expect(channel.isClosed).toBe(true)
    expectCloseAckFrame(frames[0]!)

    // The page's deadline passes: its verdict ends the server's end.
    await new Promise((resolve) => setTimeout(resolve, 10))
    page.closeTimedOut()
    expect(channel._phase).toBe('ended')
    await expect(channel.closed).resolves.toHaveProperty('message', expect.stringContaining('Channel close timed out'))
  })

  test('shutdown waits for async onClose callbacks', async () => {
    const channel = new ServerChannel<number, never>({ id: crypto.randomUUID() })
    let didFinishOnClose = false

    const frames: Uint8Array[] = []
    channel._registerChannel(getChannelMux())
    channel._attachPeer(createPeer(frames), {})
    const page = fromPage(channel, frames)
    channel.onClose(async () => {
      await new Promise((resolve) => setTimeout(resolve, 25))
      didFinishOnClose = true
    })

    page.closeRequest(100)

    await new Promise((resolve) => setTimeout(resolve, 10))
    expect(didFinishOnClose).toBe(false)
    expect(channel._phase).not.toBe('ended')

    await new Promise((resolve) => setTimeout(resolve, 25))
    expect(didFinishOnClose).toBe(true)
    expect(tagsOf(frames)).toEqual([TAG.CLOSE_ACK, TAG.CLOSE_DONE])
    page.closeDone()
    expect(channel._phase).toBe('ended')
  })
})

describe('a close whose verdict never crosses', () => {
  test('a close timeout as long as a timer holds: the server waits it and the reconnect window past it, through timers no longer than that', async () => {
    vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout', 'performance'] })
    const timers = vi.spyOn(globalThis, 'setTimeout')
    try {
      const channel = new ServerChannel<number, never>({ id: crypto.randomUUID() })
      const frames: Uint8Array[] = []
      channel._registerChannel(getChannelMux())
      channel._attachPeer(createPeer(frames), {})
      fromPage(channel, frames).closeRequest(TIMER_DELAY_MAX_MS)
      const longest = () => Math.max(...timers.mock.calls.map(([, delay]) => delay ?? 0))
      expect(longest()).toBeLessThanOrEqual(TIMER_DELAY_MAX_MS)
      await vi.advanceTimersByTimeAsync(TIMER_DELAY_MAX_MS + reconnectWindow() - 1)
      expect(channel._phase).not.toBe('ended')
      await vi.advanceTimersByTimeAsync(1)
      await expect(channel.closed).resolves.toBeInstanceOf(ChannelCloseUnknownError)
      expect(longest()).toBeLessThanOrEqual(TIMER_DELAY_MAX_MS)
    } finally {
      timers.mockRestore()
      vi.useRealTimers()
    }
  })
})

// ── Cross-close (both sides simultaneously) ──

describe('cross-close', () => {
  test('both sides close: close() resolves null when peer acks', async () => {
    const channel = new ServerChannel<number, never>({ id: crypto.randomUUID() })
    const frames: Uint8Array[] = []

    channel._registerChannel(getChannelMux())
    channel._attachPeer(createPeer(frames), {})
    const page = fromPage(channel, frames)

    // Server calls close
    const closePromise = channel.close({ timeout: 100 })
    expect(channel.isClosed).toBe(true)
    expect(frames).toHaveLength(1)
    expectCloseFrame(frames[0]!)

    // The page's CLOSE, sent before it had the server's: a cross, which the server decides. The page's CLOSE is its stop,
    // so the server sends no CLOSE_ACK.
    page.closeRequest(100)
    expect(tagsOf(frames)).toEqual([TAG.CLOSE])

    page.closeDone()
    await expect(closePromise).resolves.toBeNull()
    expect(tagsOf(frames)).toEqual([TAG.CLOSE, TAG.CLOSE_DONE])
    expect(channel._phase).toBe('ended')
  })

  test('both sides close: close() resolves the timeout error on timeout without ack', async () => {
    const channel = new ServerChannel<number, never>({ id: crypto.randomUUID() })
    const frames: Uint8Array[] = []

    channel._registerChannel(getChannelMux())
    channel._attachPeer(createPeer(frames), {})
    const page = fromPage(channel, frames)

    const closePromise = channel.close({ timeout: 10 })

    // The page's CLOSE crossed it, and the page never says it is done.
    page.closeRequest(10)

    await expect(closePromise).resolves.toBeInstanceOf(Error)
    expect(channel._phase).toBe('ended')
  })
})

// A host's request may reach back to what its call returned: srvx's on Node.js builds an undici Request on its own signal,
// which undici's FinalizationRegistry holds until that Request is collected, and the close that ends the call aborts that
// signal's request context with an error whose stack holds the channel.
describe("a channel a call returned, once its page closed it, isn't kept by its call's request", () => {
  setFlagsFromString('--expose-gc')
  const gc: () => void = runInNewContext('gc')

  test('one the call returned', async () => {
    const channel = closedByItsPage()
    // Read only once collected: a WeakRef read keeps what it refers to till the end of that job.
    for (let i = 0; i < 4; i++) {
      gc()
      await new Promise((resolve) => setTimeout(resolve, 10))
    }
    expect(channel.deref()).toBe(undefined)
  })
})

/** A request as srvx's on Node.js: an undici Request of its own on its signal. */
class HostRequest extends Request {
  readonly native = new Request(this.url, { signal: this.signal })
}

/** A channel a call returned, and the page closed once the call was over. */
function closedByItsPage(): WeakRef<ServerChannel> {
  const requestContext = createRequestContext(new HostRequest('http://test.local/_telefunc'))
  const channel = new ServerChannel({ id: crypto.randomUUID() })
  carryChannel(channel, requestContext)
  channel._attachPeer(createPeer([]), {})
  requestContext.markComplete()
  const page = fromPage(channel, [])
  page.closeRequest(100)
  // The page decides: the server ends on its verdict.
  page.closeDone()
  expect(channel._phase).toBe('ended')
  return new WeakRef(channel)
}
