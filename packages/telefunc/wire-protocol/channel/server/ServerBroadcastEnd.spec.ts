import { ServerChannel } from './ServerChannel.js'
import { ChannelOverflowError } from '../channelErrors.js'
import { EVERY_STREAM } from '../ownStream.js'
import { afterEach, describe, expect, it, onTestFinished, vi } from 'vitest'
import { config, getChannelConfig } from '../../../node/server/serverConfig.js'
import { getChannelMux } from './ChannelMux.js'
import { getGlobalObject } from '../../../utils/getGlobalObject.js'
import { Broadcast, ServerBroadcast } from './ServerBroadcast.js'
import { MemoryAccount, PublishBody } from './channelMemory.js'
import { binaryData } from '../broadcastPayload.js'
import { ServerBroadcastEnd } from './ServerBroadcastEnd.js'
import { IndexedPeer, type PeerSender } from './IndexedPeer.js'
import type { ServerReplay } from './ServerReplay.js'
import { Ingress } from '../../flowControl/PathEstimate.js'
import { disposeBackend } from '../../backend/install.js'
import { decode, encode } from '../../wire/frame.js'
import { TAG } from '../../wire/tags.js'

// A file of its own: `config.channel` is set before the first channel exists.
const MAX_PENDING_BYTES = 2 * 1024 * 1024
config.channel = { maxChannelMemory: MAX_PENDING_BYTES, maxMemory: '512m' }

afterEach(() => disposeBackend())

// A lossy publish a plain one of its stream followed is never replaced, so it counts toward the bound as a plain one does:
// where the bound can't be kept, the page fell behind and its channel ends.
it('holds no more than maxChannelMemory for a page that is away, lossy publishes a plain one followed included', () => {
  const end = awayEnd()
  let seq = 0
  for (let group = 0; group < 120; group++) {
    for (let i = 0; i < 5; i++) {
      end.deliver(PublishBody.from(new Uint8Array(32 * 1024), { seq: ++seq, timestamp: seq }, 'cursor', true))
    }
    end.deliver(PublishBody.from('"plain"', { seq: ++seq, timestamp: seq }, 'cursor', false))
  }

  expect(end._memory.heldBytes).toBeLessThanOrEqual(MAX_PENDING_BYTES)
  expect(end._phase).toBe('ended')
})

/** An end whose page attached once and is away. */
function awayEnd(): ServerBroadcastEnd {
  const end = new ServerBroadcastEnd()
  end.setOwner({ _onPagePublish() {}, _onPagePublishBinary() {} })
  end._registerChannel(getChannelMux())
  const peer = new IndexedPeer({ sender: fakeSender(false, Number.POSITIVE_INFINITY), index: 7, replay: replayOf(end) })
  end._attachPeer(peer, {})
  end._onPeerDisconnect(peer, 60_000)
  return end
}

// Random mixed publishes of two lossy streams and of none, against the rule written out: a page gets each plain publish,
// and a lossy one unless a newer lossy one of its stream came, with no plain one of the stream between, while the page
// was behind or away. A page that keeps up hands each publish to its wire at once, where it waits for the page's
// confirmation.
const PAGES = {
  'keeps up': { keepsUp: true, waiting: 0, goesAway: false },
  'keeps up, then goes away': { keepsUp: true, waiting: 0, goesAway: true },
  'is behind': { keepsUp: false, waiting: Number.POSITIVE_INFINITY, goesAway: false },
  'is behind, then goes away': { keepsUp: false, waiting: Number.POSITIVE_INFINITY, goesAway: true },
  'is away': { keepsUp: false, waiting: Number.POSITIVE_INFINITY, goesAway: false },
}
const STREAMS = [null, 'a', 'b'] as const

describe.each(Object.entries(PAGES))('to a page that %s', (page, { keepsUp, waiting, goesAway }) => {
  it.each(Array.from({ length: 300 }, (_, seed) => seed + 1))('delivers what the rule says, seed %i', (seed) => {
    const random = mulberry32(seed)
    const publishes = Array.from({ length: 1 + Math.floor(random() * 30) }, (_, i) => {
      const stream = STREAMS[Math.floor(random() * STREAMS.length)] ?? null
      return { id: i + 1, stream, lossy: stream !== null && random() < 0.6 }
    })
    const { end, peer } = pageEnd(keepsUp, waiting)
    const awayAt = page === 'is away' ? 0 : goesAway ? Math.floor(random() * publishes.length) : publishes.length
    const replacingAt = keepsUp ? awayAt : 0
    for (const [i, { id, stream, lossy }] of publishes.entries()) {
      if (i === awayAt) end._onPeerDisconnect(peer, 60_000)
      end.deliver(PublishBody.from(String(id), { seq: id, timestamp: id }, stream, lossy))
    }
    void end.close()

    // Whether a newer lossy publish of `stream` than the one at `i` replaced it.
    const replaced = (stream: string | null, i: number) => {
      for (const [j, later] of publishes.entries()) {
        if (j <= i || later.stream !== stream) continue
        if (!later.lossy) return false
        if (j >= replacingAt) return true
      }
      return false
    }
    const owed = publishes.filter(({ stream, lossy }, i) => !lossy || !replaced(stream, i)).map(({ id }) => id)
    const read = replayedIds(end)
    const streamOf = new Map(publishes.map(({ id, stream }) => [id, stream]))
    // Within a stream in the order they were delivered; across streams a held lossy one may go after a later plain one.
    for (const stream of STREAMS) {
      const ofStream = (ids: number[]) => ids.filter((id) => streamOf.get(id) === stream)
      expect(ofStream(read)).toEqual(ofStream(owed))
    }
    const plain = publishes.filter(({ lossy }) => !lossy).map(({ id }) => id)
    expect(read.filter((id) => plain.includes(id))).toEqual(plain)
    end._release()
  })
})

/** An attached page's end whose path takes its lossy publishes at once where it `keepsUp`, else falls behind, with
 *  `waiting` of its newest publishes not yet taken by its wire. */
function pageEnd(keepsUp: boolean, waiting: number) {
  const end = new ServerBroadcastEnd()
  end.setOwner({ _onPagePublish() {}, _onPagePublishBinary() {} })
  const peer = attachPage(end, keepsUp, waiting)
  return { end, peer }
}

function attachPage(end: ServerChannel, keepsUp: boolean, waiting = 0): IndexedPeer {
  if (end._replayBuffer === null) end._registerChannel(getChannelMux())
  const peer = new IndexedPeer({ sender: fakeSender(keepsUp, waiting), index: 7, replay: replayOf(end) })
  end._attachPeer(peer, { want: { version: 1, text: true, binary: true } })
  return peer
}

/** A wire whose path takes a lossy publish at once where the page `keepsUp`, and else falls behind, with `waiting` of
 *  its newest publishes not yet taken by its socket. */
function fakeSender(keepsUp: boolean, waiting: number): PeerSender {
  return {
    send() {},
    carry() {},
    bufferedAmount: () => 0,
    ingress: new Ingress({ sendReceipt() {} }),
    lossyTakes: () => keepsUp,
    lossyFallsBehind: () => !keepsUp,
    wakeOnRoom() {},
    demand() {},
    terminate() {},
    sendPublish(index, seq, body) {
      this.send(encode.publishTo(index, seq))
      this.send(body)
    },
    waitingPublishes: () => waiting,
    dropWaitingPublishes() {},
    dropUngiven: () => 0,
    dropWaitingFrom() {},
  }
}

/** The ids of the publishes a reconnect of `end`'s page would get, in order. */
function replayedIds(end: ServerBroadcastEnd): number[] {
  return replayOf(end)
    .getAfter(0)
    .map((frame) => decode(frame))
    .flatMap((decoded) => (decoded.tag === TAG.PUBLISH ? [Number(decoded.text)] : []))
}

function replayOf(end: ServerChannel): ServerReplay {
  const replay = end._replayBuffer
  if (replay === null) throw new Error('The end has no replay')
  return replay
}

/** A seeded random number in [0, 1). */
function mulberry32(seed: number): () => number {
  let state = seed
  return () => {
    state = (state + 0x6d2b79f5) | 0
    let t = Math.imul(state ^ (state >>> 15), 1 | state)
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296
  }
}

it('a call without a session token applies no want to any channel, though the broadcast came from a call without one', () => {
  const mux = getChannelMux()
  const end = new ServerBroadcastEnd()
  let wants = 0
  end.setOwner({
    _onPagePublish() {},
    _onPagePublishBinary() {},
    _onPageWantParts() {
      wants++
    },
  })
  const call = new Request('https://example.test/_telefunc', { method: 'POST' })
  mux.registerChannel(end)
  expect(
    mux.applyCallWants(call, [{ channel: end.id, version: 1, text: false, binary: false, parts: {} }]),
  ).toBeUndefined()
  expect(wants).toBe(0)
  end.abort()
})

const ledger = getGlobalObject('channelMemory.ts', { total: 0, maxMemory: 0, reserved: 0, accounts: new Set() })

it('registers each pending hold of a shared publish and leaves unlisted releases off the ledger', () => {
  const { total, accounts } = ledger
  const accountCount = accounts.size
  const listed = new MemoryAccount()
  const pending = new MemoryAccount({}, 'unlisted')
  const abandoned = new MemoryAccount({}, 'unlisted')
  const body = new PublishBody(encode.publish('1', { seq: 1, timestamp: 1 }), 'cursor', true)
  const replaced = new PublishBody(encode.publish('2', { seq: 2, timestamp: 2 }), 'cursor', true)
  try {
    listed.hold(body)
    pending.hold(body)
    pending.hold(body)
    abandoned.hold(body)
    pending.hold(replaced)
    pending.letGo(replaced)
    expect(body.refs).toBe(1)
    expect(ledger.total).toBe(total + body.heldBytes)
    expect(accounts.size).toBe(accountCount + 1)

    abandoned.release()
    expect(body.refs).toBe(1)
    expect(ledger.total).toBe(total + body.heldBytes)

    pending.list()
    expect(body.refs).toBe(3)
    expect(replaced.refs).toBe(0)
    expect(pending.heldBytes).toBe(2 * body.heldBytes)
    // Each listed page holds its own head of the body, which the ledger counted once.
    expect(ledger.total).toBe(total + body.heldBytes + 2 * body.holdCost)
    expect(accounts.size).toBe(accountCount + 2)
  } finally {
    pending.letGo(body)
    pending.letGo(body)
    listed.letGo(body)
    pending.release()
    listed.release()
  }
  expect(body.refs).toBe(0)
  expect(ledger.total).toBe(total)
  expect(accounts.size).toBe(accountCount)
})

it.each(['before first attach', 'while disconnected'])(
  'drops unhanded lossy publishes on abort %s and delivers the rest before ABORT',
  (state) => {
    const end = new ServerBroadcast({ key: 'abort-away' })._end
    end._registerChannel(getChannelMux())
    const replay = replayOf(end)
    if (state === 'while disconnected') {
      const peer = attachPage(end, true)
      end._onPeerDisconnect(peer, 60_000)
    }
    onTestFinished(() => end._release())
    const publishes = [
      { id: 1, stream: 'cursor', lossy: true },
      { id: 2, stream: 'cursor', lossy: false },
      { id: 3, stream: 'position', lossy: true },
      { id: 4, stream: EVERY_STREAM, lossy: false },
      { id: 5, stream: 'cursor', lossy: true },
      { id: 6, stream: 'position', lossy: false },
    ]
    const bodies = publishes.map(({ id, stream, lossy }) => {
      const body = PublishBody.from(String(id), { seq: id, timestamp: id }, stream, lossy)
      end.deliver(body)
      return body
    })
    expect(bodies.map((body) => body.refs)).toEqual([1, 1, 1, 1, 1, 1])
    end.abort('stopped')
    expect(bodies.map((body) => body.refs)).toEqual([1, 1, 1, 1, 0, 1])
    expect(end._memory.heldBytes).toBe(bodies.filter((_, i) => i !== 4).reduce((sum, body) => sum + body.heldBytes, 0))

    attachPage(end, true)
    expect(replayedIds(end)).toEqual([1, 2, 3, 4, 6])
    expect(replay.getAfter(0).map(decode).at(-1)?.tag).toBe(TAG.ABORT)
  },
)

// Near `maxMemory`, a newer lossy publish takes the place of the ones before it that its pages' wires took, as it does of
// those it holds for a page that is away or has yet to attach: two pages sharing two bodies of which only one fits keep
// their channels.
it.each([0, 1, 2])(
  "a lossy publish near `maxMemory` replaces the one before it that two pages hold, %i of them before their first attach, and neither page's channel ends",
  async (beforeFirstAttach) => {
    const maxMemory = ledger.maxMemory
    ledger.maxMemory = 2 * 1024 * 1024
    const ends = [0, 1].map((i) => (i < beforeFirstAttach ? unattachedEnd() : pageEnd(true, 0).end))
    onTestFinished(() => {
      for (const end of ends) end._release()
      ledger.maxMemory = maxMemory
    })
    for (const seq of [1, 2]) {
      const body = PublishBody.from(new Uint8Array(1200 * 1024), { seq, timestamp: seq }, 'cursor', true)
      for (const end of ends) end.deliver(body)
    }
    // An end that can't hold the newest ends once the call that cut it returns.
    await Promise.resolve()

    expect(ends.map((end) => end._phase)).toEqual(['open', 'open'])
    for (const end of ends) if (!end.isAttached) attachPage(end, true)
    const replayedSeqs = (end: ServerBroadcastEnd) =>
      replayOf(end)
        .getAfter(0)
        .map(decode)
        .flatMap((decoded) => (decoded.tag === TAG.PUBLISH_BINARY ? [decoded.info.seq] : []))
    expect(ends.map(replayedSeqs)).toEqual([[2], [2]])
  },
)

// A page yet to attach holds no more than `maxChannelMemory`, though `maxMemory` has room: a publish past it, once the
// stale lossy ones went, ends that page's channel alone and lets go of what it held, while a page attached keeps it.
it.each([
  { name: 'a 2,000,000-byte plain publish', ends: false, publishes: [[2_000_000, 'camera', false]] },
  { name: 'a 2,000,000-byte lossy publish', ends: false, publishes: [[2_000_000, 'camera', true]] },
  { name: 'a 2,200,000-byte plain publish', ends: true, publishes: [[2_200_000, 'camera', false]] },
  { name: 'a 2,200,000-byte lossy publish', ends: true, publishes: [[2_200_000, 'camera', true]] },
  {
    name: 'three 800,000-byte lossy publishes, one stale',
    ends: false,
    publishes: [
      [800_000, 'camera', true],
      [800_000, 'screen', true],
      [800_000, 'camera', true],
    ],
  },
] as const)('$name to a page yet to attach ends its channel: $ends', async ({ ends, publishes }) => {
  const maxMemory = ledger.maxMemory
  ledger.maxMemory = 32 * 1024 * 1024
  const unattached = unattachedEnd()
  const { end: attached } = pageEnd(true, 0)
  onTestFinished(() => {
    unattached._release()
    attached._release()
    ledger.maxMemory = maxMemory
  })
  for (const [seq, [bytes, stream, lossy]] of publishes.entries()) {
    const body = PublishBody.from(new Uint8Array(bytes), { seq: seq + 1, timestamp: seq + 1 }, stream, lossy)
    unattached.deliver(body)
    attached.deliver(body)
  }
  const held = unattached._memory.heldBytes > 0
  await Promise.resolve()

  expect({
    held,
    phase: unattached._phase,
    overflowed: unattached._phase === 'ended' && unattached._endError() instanceof ChannelOverflowError,
    attached: attached._phase,
  }).toEqual({ held: !ends, phase: ends ? 'ended' : 'open', overflowed: ends, attached: 'open' })
})

/** An end whose page wanted its publishes in a call, and has yet to attach. */
function unattachedEnd(): ServerBroadcastEnd {
  const end = new ServerBroadcastEnd()
  end.setOwner({ _onPagePublish() {}, _onPagePublishBinary() {} })
  end._registerChannel(getChannelMux())
  return end
}
