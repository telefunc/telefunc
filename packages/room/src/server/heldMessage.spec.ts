import { getEventListeners } from 'node:events'
import { expect, it, onTestFinished, vi } from 'vitest'
import { config } from 'telefunc'
import { ChannelOverflowError } from 'telefunc/client'
import { MemoryAccount } from 'telefunc/__internal'
import { createRequestContext } from '../../../telefunc/dist/node/server/context/requestContext.js'
import { serializeTelefunctionResult } from '../../../telefunc/dist/node/server/runTelefunc/serializeTelefunctionResult.js'
import { getGlobalObject } from '../../../telefunc/dist/utils/getGlobalObject.js'
import { getChannelMux } from '../../../telefunc/dist/wire-protocol/channel/server/ChannelMux.js'
import { ServerBroadcastEnd } from '../../../telefunc/dist/wire-protocol/channel/server/ServerBroadcastEnd.js'
import { IndexedPeer } from '../../../telefunc/dist/wire-protocol/channel/server/IndexedPeer.js'
import { Ingress } from '../../../telefunc/dist/wire-protocol/flowControl/PathEstimate.js'
import { ServerChannel } from '../../../telefunc/dist/wire-protocol/channel/server/ServerChannel.js'
import { decode, encode } from '../../../telefunc/dist/wire-protocol/wire/frame.js'
import { TAG } from '../../../telefunc/dist/wire-protocol/wire/tags.js'
import type { Want } from '../../../telefunc/dist/wire-protocol/wire/payloads.js'
import { Room } from '../index.js'

config.channel = { maxMemory: '2m', maxChannelMemory: '2m' }

it('releases eight 250 KB DMs sent to Room members before they are returned to a page', async () => {
  const ledger = getGlobalObject('channelMemory.ts', { total: 0, accounts: new Set() })
  const mux = getChannelMux()
  const room = await Room.getOrCreate('held-dm')
  onTestFinished(async () => {
    await Room.close(room.id)
  })
  const alice = await room.join({ meta: { name: 'alice' } })
  const message = 'X'.repeat(250_000)

  for (let i = 0; i < 8; i++) {
    const bob = await room.join({ meta: { name: 'bob-' + i } })
    await alice.send(bob, message)
    const end = endOfReturned(bob, 's' + i)
    try {
      const body = end.newestUnhanded
      const replay = end._replayBuffer
      if (!body || !replay) throw new Error('Expected a DM held for first attach')
      expect(body.refs).toBe(1)
      expect(ledger.total).toBe(body.heldBytes)

      attachPage(end)
      expect(replay.getAfter(0).includes(body.frame)).toBe(true)
      // The page's RECEIPT says it has every frame the replay holds.
      end._onGrant({ ix: 0, lastSeq: replay.seq, byteLimit: 1024 * 1024, msgLimit: 1024 })
      expect(body.refs).toBe(0)
      expect(end._memory.heldBytes).toBe(0)
      expect(ledger.total).toBe(0)
      expect(end.isClosed).toBe(false)
    } finally {
      end._onPeerGone(new Error('Page left'))
    }
    expect(ledger.total).toBe(0)
    expect(ledger.accounts.size).toBe(0)
  }

  const channel = new ServerChannel()
  channel._registerChannel(mux)
  try {
    const send = channel.send('x'.repeat(400_000))
    attachPage(channel)
    await expect(send).resolves.toBeUndefined()
  } finally {
    channel._onPeerGone(new Error('Page left'))
  }
  expect(ledger.total).toBe(0)
  expect(ledger.accounts.size).toBe(0)
})

it('releases the room message iterator after an abort or a throw with no value', async () => {
  const room = await Room.create('message-cancellation')
  onTestFinished(() => Room.close(room.id))
  const controller = new AbortController()
  const aborted = room.messages({ signal: controller.signal })
  const read = aborted.next()
  controller.abort(new Error('stopped'))
  await expect(read).rejects.toThrow('stopped')
  await expect(aborted.next()).resolves.toEqual({ done: true, value: undefined })

  const thrown = room.messages()
  const waiting = thrown.next()
  await expect(thrown.throw?.(undefined)).rejects.toBeUndefined()
  await expect(waiting).resolves.toEqual({ done: true, value: undefined })
  await expect(thrown.next()).resolves.toEqual({ done: true, value: undefined })
})

it('bounds four concurrent room message iterators by the shared channel memory cap', async () => {
  const ledger = getGlobalObject('channelMemory.ts', { total: 0, accounts: new Set() })
  const room = await Room.create('held-room-messages')
  const readers = Array.from({ length: 4 }, () => room.messages())
  onTestFinished(async () => {
    for (const reader of readers) await reader.return?.()
    await Room.close(room.id)
  })
  const started = readers.map((reader) => reader.next())
  await Room.publish(room.id, 'first')
  await Promise.all(started)
  await Room.publish(room.id, 'X'.repeat(750_000))
  await Room.publish(room.id, 'Y'.repeat(750_000))
  expect(ledger.total).toBeLessThanOrEqual(2 * 1024 * 1024)
  const results = await Promise.allSettled(readers.map((reader) => reader.next()))
  expect(results.some((result) => result.status === 'rejected' && result.reason instanceof ChannelOverflowError)).toBe(
    true,
  )
  for (const reader of readers) await reader.return?.()
  expect(ledger.total).toBe(0)
})

it('counts unread messages from closed rooms against the shared channel memory cap', async () => {
  const ledger = getGlobalObject('channelMemory.ts', { total: 0, accounts: new Set() })
  const first = await Room.create('closed-messages-first')
  const second = await Room.create('closed-messages-second')
  const controller = new AbortController()
  const reader = first.messages({ signal: controller.signal })
  const other = second.messages()
  onTestFinished(async () => {
    await reader.return?.()
    await other.return?.()
    await Room.close(first.id)
    await Room.close(second.id)
  })

  const started = reader.next()
  await Room.publish(first.id, 'first')
  await started
  const payload = 'X'.repeat(1_500_000)
  await Room.publish(first.id, payload)
  expect(ledger.total).toBe(1_500_066)

  await Room.close(first.id)
  expect(getEventListeners(controller.signal, 'abort')).toHaveLength(0)
  controller.abort()
  const otherStarted = other.next()
  await Room.publish(second.id, 'first')
  await otherStarted
  await Room.publish(second.id, 'Y'.repeat(1_500_000))
  await Room.close(second.id)
  expect(ledger.total).toBe(1_500_066)
  await expect(other.next()).rejects.toBeInstanceOf(ChannelOverflowError)

  await expect(reader.next()).resolves.toMatchObject({ done: false, value: { type: 'text', data: payload } })
  expect(ledger.total).toBe(0)
  await expect(reader.next()).resolves.toEqual({ done: true, value: undefined })
})

it('releases the memory account of an empty Room iterator on close', async () => {
  const room = await Room.create('closed-messages-empty')
  const reader = room.messages()
  onTestFinished(async () => {
    await reader.return?.()
    await Room.close(room.id)
  })
  const started = reader.next()
  await Room.publish(room.id, 'first')
  await started

  const release = vi.spyOn(MemoryAccount.prototype, 'release')
  try {
    await Room.close(room.id)
    expect(release).toHaveBeenCalledOnce()
  } finally {
    release.mockRestore()
  }
  await expect(reader.next()).resolves.toEqual({ done: true, value: undefined })
})

// A late viewer's retained keyframe goes to that viewer alone: the newer frame the others' wires took, which their
// reconnect resends, stays. A newer live frame reaches every viewer, so it replaces the one before it on each.
it("a late viewer's retained keyframe leaves the newer live frame in the other viewers' replay", async () => {
  const room = await Room.create('retained-keyframe')
  onTestFinished(() => Room.close(room.id))
  const camera = await room.join({ meta: { name: 'camera' } })
  const parts = { members: [], tracks: [[camera.id, 'camera']] }
  const watch = (session: string) => {
    const end = endOfReturned(room, session)
    attachPage(end, { want: { version: 1, text: false, binary: true, parts } })
    return end
  }
  const viewers = [watch('a'), watch('b')]
  onTestFinished(() => leave(viewers))
  await vi.waitFor(() => expect(camera.demand).toHaveLength(1))

  await camera.publishBinary(new Uint8Array(1200 * 1024), { track: 'camera', lossy: true, retain: true })
  await camera.publishBinary(new Uint8Array(1200 * 1024), { track: 'camera', lossy: true })
  expect(viewers.map(replayedSeqs)).toEqual([[2], [2]])

  const late = watch('late')
  viewers.push(late)
  await vi.waitFor(() => expect(late.isClosed || replayedSeqs(late).length > 0).toBe(true))
  expect(viewers.slice(0, 2).map((end) => [end._phase, replayedSeqs(end)])).toEqual([
    ['open', [2]],
    ['open', [2]],
  ])
})

// Each viewer's reference to a live frame takes room the frame's admission didn't count: a viewer it would put past the
// budget first lets go of the frame the live one replaces, as one waiting for its first attach does.
it('a live lossy frame near the budget reaches 32 viewers, one yet to attach, without closing any', async () => {
  const room = await Room.create('live-fan-out')
  onTestFinished(() => Room.close(room.id))
  const camera = await room.join({ meta: { name: 'camera' } })
  const want = { version: 1, text: false, binary: true, parts: { members: [], tracks: [[camera.id, 'camera']] } }
  const viewers: ServerBroadcastEnd[] = []
  onTestFinished(() => leave(viewers))
  for (let i = 0; i < 32; i++) {
    const end = endOfReturned(room, 'fan-out-' + i)
    viewers.push(end)
    if (i < 31) attachPage(end, { want })
    else await end._applyCallWant(want, new AbortController().signal, 2000)
  }
  await vi.waitFor(() => expect(camera.demand).toHaveLength(1))

  for (const seq of [1, 2]) {
    await camera.publishBinary(new Uint8Array(887 * 1024).fill(seq), { track: 'camera', lossy: true })
  }
  await Promise.resolve()
  expect(viewers.filter((end) => end.isClosed)).toHaveLength(0)

  const pending = viewers[31]
  if (!pending) throw new Error('Expected the viewer yet to attach')
  attachPage(pending, { want })
  await Promise.resolve()
  expect(replayedSeqs(pending)).toEqual([2])
  expect(viewers.filter((end) => end.isClosed)).toHaveLength(0)
})

// The socket's sender keeps a viewer's newer live frame in its mailbox until the socket takes it: no receipt comes here.
it.each(['first attach', 'late keyframe'])('checks %s through the socket mux', async (scenario) => {
  const id = scenario.replace(' ', '-')
  const room = await Room.create('socket-mux-' + id)
  onTestFinished(() => Room.close(room.id))
  const camera = await room.join({ meta: { name: 'camera' } })
  const want = { version: 1, text: false, binary: true, parts: { members: [], tracks: [[camera.id, 'camera']] } }
  const first = scenario === 'first attach'
  const viewers = Array.from({ length: first ? 31 : 2 }, (_, i) => socketPage(room, `${id}-${i}`, want))
  for (const viewer of viewers) await viewer.attach()
  const late = socketPage(room, `${id}-late`, want)
  if (first) {
    const call = new Request('http://localhost/_telefunc?session=' + late.sessionId)
    await getChannelMux().applyCallWants(call, [{ channel: late.end.id, ...want }])
  }
  await vi.waitFor(() => expect(camera.demand).toHaveLength(1))
  for (const seq of [1, 2]) {
    const frame = new Uint8Array((first ? 887 : 1200) * 1024).fill(seq)
    await camera.publishBinary(frame, { track: 'camera', lossy: true, retain: !first && seq === 1 })
  }
  expect(viewers.map(({ end }) => waitingSeqs(end))).toEqual(viewers.map(() => [2]))

  await late.attach()
  await vi.waitFor(() => expect(late.end.isClosed || replayedSeqs(late.end).length > 0).toBe(true))
  expect({
    incumbentsClosed: viewers.filter((v) => v.end.isClosed).length,
    lateOverflow: late.end.isClosed && late.end._endError() instanceof ChannelOverflowError,
    lateReplay: replayedSeqs(late.end),
  }).toEqual(
    first
      ? { incumbentsClosed: 0, lateOverflow: false, lateReplay: [2] }
      : { incumbentsClosed: 0, lateOverflow: true, lateReplay: [] },
  )
})

// A late page's retained message goes to that page alone: where it can't fit, that page ends, and no camera viewer does.
it.each([64, 1200])("a late page's %i KiB retained message closes no camera viewer", async (kib) => {
  const room = await Room.create('retained-text-' + kib)
  onTestFinished(() => Room.close(room.id))
  const camera = await room.join({ meta: { name: 'camera' } })
  const want = { version: 1, text: false, binary: true, parts: { members: [], tracks: [[camera.id, 'camera']] } }
  const viewers = [0, 1].map((i) => socketPage(room, `retained-text-${kib}-${i}`, want))
  for (const viewer of viewers) await viewer.attach()
  await vi.waitFor(() => expect(camera.demand).toHaveLength(1))
  for (const seq of [1, 2]) {
    await camera.publishBinary(new Uint8Array(1200 * 1024).fill(seq), { track: 'camera', lossy: true })
  }
  const text = 'X'.repeat(kib * 1024)
  await camera.publish(text, { retain: true })

  const late = socketPage(room, `retained-text-${kib}-late`, { version: 1, text: true, binary: false })
  await late.attach()
  await vi.waitFor(() => expect(late.end.isClosed || replayedTexts(late.end).length > 0).toBe(true))
  expect({
    viewers: viewers.map(({ end }) => [end._phase, waitingSeqs(end)]),
    lateOverflow: late.end.isClosed && late.end._endError() instanceof ChannelOverflowError,
    lateReceived: replayedTexts(late.end).some((received) => received.includes(text)),
  }).toEqual({
    viewers: [
      ['open', [2]],
      ['open', [2]],
    ],
    lateOverflow: kib === 1200,
    lateReceived: kib === 64,
  })
})

// A burst its socket hasn't taken waits whole in the mailbox; near the budget, only its newest frame stays.
it.each(['screen frame', 'late keyframe'])(
  'a camera burst waiting for the socket leaves room for a %s',
  async (next) => {
    const id = next.replace(' ', '-')
    const room = await Room.create('camera-burst-' + id)
    onTestFinished(() => Room.close(room.id))
    const camera = await room.join({ meta: { name: 'camera' } })
    const tracks = [[camera.id, 'camera'], ...(next === 'screen frame' ? [[camera.id, 'screen']] : [])]
    const want = { version: 1, text: false, binary: true, parts: { members: [], tracks } }
    const viewer = socketPage(room, `burst-${id}-0`, want)
    await viewer.attach()
    await vi.waitFor(() => expect(camera.demand).toHaveLength(tracks.length))
    for (const [i, kib] of [800, 750, 750, 400].entries()) {
      const frame = new Uint8Array(kib * 1024).fill(i + 1)
      await camera.publishBinary(frame, { track: 'camera', lossy: true, retain: i === 0 })
    }
    // A healthy burst below the budget keeps every frame.
    expect(waitingSeqs(viewer.end)).toEqual([3, 4])

    if (next === 'screen frame') {
      await camera.publishBinary(new Uint8Array(800 * 1024).fill(9), { track: 'screen', lossy: true })
      expect([viewer.end._phase, waitingSeqs(viewer.end)]).toEqual(['open', [4, 1]])
      return
    }
    const late = socketPage(room, `burst-${id}-late`, want)
    await late.attach()
    await vi.waitFor(() => expect(late.end.isClosed || replayedSeqs(late.end).length > 0).toBe(true))
    expect([viewer.end._phase, late.end._phase, replayedSeqs(late.end)]).toEqual(['open', 'open', [1]])
  },
)

// A frame of a track no page wants reaches the server's listener and takes no room from the pages.
it("a frame only the server's listener wants closes no camera viewer", async () => {
  const room = await Room.create('server-listener')
  onTestFinished(() => Room.close(room.id))
  const camera = await room.join({ meta: { name: 'camera' } })
  const want = { version: 1, text: false, binary: true, parts: { members: [], tracks: [[camera.id, 'camera']] } }
  const viewer = socketPage(room, 'server-listener-0', want)
  await viewer.attach()
  const listener = vi.fn()
  onTestFinished(room.subscribeBinary(listener, { track: 'screen' }))
  await vi.waitFor(() => expect(camera.demand).toHaveLength(2))
  for (const seq of [1, 2]) {
    await camera.publishBinary(new Uint8Array(1200 * 1024).fill(seq), { track: 'camera', lossy: true })
  }

  await camera.publishBinary(new Uint8Array(1200 * 1024), { track: 'screen', lossy: true })
  await vi.waitFor(() => expect(listener).toHaveBeenCalledOnce())
  expect([viewer.end._phase, waitingSeqs(viewer.end)]).toEqual(['open', [2]])
})

// A page that reconnects before the server sees its old socket close (a half-open socket, or SSE moving to a WebSocket)
// gets the frame that waited for the old socket on the new one, though the frame it made stale is gone from the replay.
it('a frame waiting for a socket that its page replaced before it closed goes on the new socket', async () => {
  const room = await Room.create('half-open')
  onTestFinished(() => Room.close(room.id))
  const camera = await room.join({ meta: { name: 'camera' } })
  const want = { version: 1, text: false, binary: true, parts: { members: [], tracks: [[camera.id, 'camera']] } }
  const viewer = socketPage(room, 'half-open-0', want)
  const first = await viewer.attach()
  await vi.waitFor(() => expect(camera.demand).toHaveLength(1))
  for (const seq of [1, 2]) {
    await camera.publishBinary(new Uint8Array(1200 * 1024).fill(seq), { track: 'camera', lossy: true })
  }
  expect([waitingSeqs(viewer.end), replayedSeqs(viewer.end)]).toEqual([[2], []])

  const second = await viewer.attach()
  getChannelMux().onWireClosed(first.wire, 'transient')
  expect({
    phase: viewer.end._phase,
    waiting: waitingSeqs(viewer.end),
    sentOnSecond: binarySeqs(second.sent.filter((frame) => frame[0] === TAG.PUBLISH_BINARY)),
  }).toEqual({ phase: 'open', waiting: [], sentOnSecond: [2] })
})

/** A page of `sessionId` that `returned` was returned to, on a socket of the real mux, wanting `want`. Its sender keeps a
 *  newer live frame in its mailbox until the socket takes it, and no receipt comes here. Each attach opens a socket, a
 *  reconnect from the second on, and returns it with the frames sent on it. */
function socketPage(returned: unknown, sessionId: string, want: Want) {
  const end = endOfReturned(returned, sessionId)
  let attempt = 0
  const attach = async () => {
    const mux = getChannelMux()
    const wire = {}
    const sent: Uint8Array[] = []
    onTestFinished(() => {
      mux.onWireClosed(wire, 'pageLeft')
    })
    mux.onWireOpen(wire, {
      type: 'ws',
      wholeMessages: true,
      bufferedAmount: () => 0,
      sendNow: (_wire, frame) => sent.push(frame),
      close() {},
      getConnId: () => null,
    })
    attempt++
    const open = [{ id: end.id, ix: 0, lastSeq: 0, ...(attempt === 1 && { initial: true as const }), want }]
    await mux.onWireMessage(wire, encode.reconcile({ sessionId, attempt, open }))
    return { wire, sent }
  }
  return { sessionId, end, attach }
}

/** The seqs of the binary publishes waiting in `end`'s lossy mailboxes, each mailbox's oldest first. */
function waitingSeqs(end: ServerBroadcastEnd): number[] {
  return [...end['lossyStreams'].values()].flatMap((lossy) =>
    binarySeqs([...lossy['mailbox']].map(({ unit }) => unit.frame)),
  )
}

/** The seqs of the binary publishes `end` holds to replay. */
function replayedSeqs(end: ServerBroadcastEnd): number[] {
  return binarySeqs(end._replayBuffer?.getAfter(0) ?? [])
}

/** The seqs of the binary publishes among `frames`. */
function binarySeqs(frames: Uint8Array[]): number[] {
  return frames
    .map((frame) => decode(frame))
    .flatMap((decoded) => (decoded.tag === TAG.PUBLISH_BINARY ? [decoded.info.seq] : []))
}

/** The texts of the publishes `end` holds to replay. */
function replayedTexts(end: ServerBroadcastEnd): string[] {
  return (end._replayBuffer?.getAfter(0) ?? [])
    .map((frame) => decode(frame))
    .flatMap((decoded) => (decoded.tag === TAG.PUBLISH ? [decoded.text] : []))
}

/** Its pages leave: an ended channel, kept for its page, lets go of what it holds. */
function leave(ends: ServerBroadcastEnd[]): void {
  for (const end of ends) {
    if (end.isClosed) getChannelMux().letGoEnded(end.id)
    else end._onPeerGone(new Error('Page left'))
  }
}

/** The channel of `returned`, a Room view or participant a telefunction returned to a page of `session`. */
function endOfReturned(returned: unknown, session: string): ServerBroadcastEnd {
  const request = new Request('http://localhost/_telefunc?session=' + session, { method: 'POST' })
  serializeTelefunctionResult({
    telefunctionName: 'onJoin',
    telefuncFilePath: '/test.telefunc.ts',
    context: {},
    requestContext: createRequestContext(request),
    streamTransport: 'binary-inline',
    useNodeStream: false,
    serverConfig: { log: { shieldErrors: { dev: false, prod: false } } },
    telefunctionReturn: returned,
    telefunctionAborted: false,
  })
  const end = [...getChannelMux()['channels'].values()].at(-1)?.channel
  if (!(end instanceof ServerBroadcastEnd)) throw new Error('Expected a Room channel')
  return end
}

function attachPage(channel: ServerChannel, state = {}): void {
  const replay = channel._replayBuffer
  if (!replay) throw new Error('Expected a replay for the registered channel')
  const peer = new IndexedPeer({
    sender: {
      send() {},
      sendPublish() {},
      carry() {},
      bufferedAmount: () => 0,
      ingress: new Ingress({ sendReceipt() {} }),
      lossyTakes: () => true,
      lossyFallsBehind: () => false,
      wakeOnRoom() {},
      demand() {},
      terminate() {},
      waitingPublishes: () => 0,
      dropWaitingPublishes() {},
      dropUngiven: () => 0,
      dropWaitingFrom() {},
    },
    index: 0,
    replay,
  })
  channel._attachPeer(peer, state)
}
