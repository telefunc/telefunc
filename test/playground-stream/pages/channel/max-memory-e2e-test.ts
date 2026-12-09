export { testMaxMemory, MAX_MEMORY }

import { page, test, expect, expectLog, autoRetry, getServerUrl, sleep } from '@brillout/test-e2e'
import { navigate, getResult, reconnectAtFullDelay, defined } from '../../e2e-utils'
import { serverState, runServerAction } from '../../control'
import { request, type IncomingMessage } from 'node:http'
import { startFaultyLink } from '../../faulty-link'
import type { LaneView } from '../../lane'
import type { ChannelState } from './Channel'
import { PING_INTERVAL_MS } from '../../laneEnv'
import {
  CHANNEL_TRANSPORT,
  CREDIT_MSG_WINDOW_MAX,
  MAX_CHANNELS_PER_CONNECTION,
  WIRE_RECV_BACKLOG_BASE_FRAMES,
  WIRE_VERSION,
  WS_CLOSE_PAGE_LEFT,
} from '../../../../packages/telefunc/wire-protocol/constants'
import { encodeSseRequest } from '../../../../packages/telefunc/wire-protocol/wire/envelope'
import {
  decode,
  encode,
  lengthBytes,
  messageFrames,
  writeMessageFrame,
} from '../../../../packages/telefunc/wire-protocol/wire/frame'
import { TAG } from '../../../../packages/telefunc/wire-protocol/wire/tags'
import { pingDeadline } from '../../../../packages/telefunc/wire-protocol/wire/pingDeadline'
import type { ChannelMemoryPeak } from '../../channel-memory'
import { sendRefusedWarning } from '../../../utils'
import { burstOf, burstWhileOffline, memoryPeakOf } from './burst-e2e'

/** The channel page's state. */
const stateOf = () => getResult<ChannelState>('#channel-state')

/** POSTs `body` as a page's SSE request: its status, and its answer, which it reads no further than its first chunk. */
async function postSse(body: Blob): Promise<{ status: number; res: IncomingMessage }> {
  const bytes = Buffer.from(await body.arrayBuffer())
  return new Promise((resolve, reject) => {
    const req = request(
      `${getServerUrl()}/_telefunc?wire=${WIRE_VERSION}`,
      { method: 'POST', headers: { 'x-telefunc-request': 'sse' } },
      (res) => {
        res.once('data', () => {
          res.pause()
          resolve({ status: res.statusCode ?? 0, res })
        })
        res.once('end', () => resolve({ status: res.statusCode ?? 0, res }))
      },
    )
    req.on('error', reject)
    req.end(bytes)
  })
}

/** PINGs that list as many ended channels as a page may have: each PONG answers each. */
const ended = Array.from({ length: MAX_CHANNELS_PER_CONNECTION }, (_, i) => ({ ix: i + 1, lastSeq: 0 }))
const widePings = (count: number) => Array.from({ length: count }, () => encode.ping(ended))

/** A page of the test's own, whose session holds one channel of `onUnreadEventStream`, and whose event stream it stops
 *  reading at its first chunk. */
async function openUnreadEventStream() {
  const call = await fetch(`${getServerUrl()}/_telefunc`, {
    method: 'POST',
    headers: { 'x-telefunc-request': 'txt' },
    body: JSON.stringify({
      file: '/pages/channel/MaxMemory.telefunc.ts',
      name: 'onUnreadEventStream',
      args: [],
    }),
  })
  const { channelId } = JSON.parse(await call.text()).ret as { channelId: string }
  const connId = crypto.randomUUID()
  const reconcile = encode.reconcile({
    sessionId: crypto.randomUUID(),
    attempt: 1,
    open: [{ id: channelId, ix: 0, lastSeq: 0, initial: true }],
  })
  const { res } = await postSse(encodeSseRequest({ connId, streamResponse: true }, [reconcile]))
  return {
    channelId,
    /** How the server ended the channel, or undefined while it is open. */
    ended: async () => (await serverState())[`unreadEventStream_${channelId}`],
    /** The page reads its event stream again, to its end. */
    catchUp: () => void res.on('data', () => {}).resume(),
    pings: (count = 10) => postSse(encodeSseRequest({ connId }, widePings(count))),
  }
}

/** The WebSockets `openWebSocket()` opened that the test hasn't closed yet. */
const webSockets = new Set<WebSocket>()

/** Each test that opens a WebSocket closes them all as it ends, however it ends. */
function closeWebSockets() {
  for (const ws of webSockets) ws.close(WS_CLOSE_PAGE_LEFT)
  webSockets.clear()
}

/** A WebSocket of a page of the test's own, through `origin`: the texts it receives, the upgrades it is READY for, and
 *  the indexes each RECONCILED attaches. */
async function openWebSocket(origin = getServerUrl()) {
  const url = new URL(`/_telefunc?_telefunc=ws&wire=${WIRE_VERSION}`, origin)
  url.protocol = 'ws:'
  const ws = new globalThis.WebSocket(url)
  webSockets.add(ws)
  ws.binaryType = 'arraybuffer'
  const texts: unknown[] = []
  const ready: string[] = []
  const attached: number[][] = []
  ws.onmessage = ({ data }: MessageEvent<ArrayBuffer>) => {
    for (const raw of messageFrames(new Uint8Array(data))) {
      const frame = decode(raw)
      if (frame.tag === TAG.TEXT) texts.push(JSON.parse(frame.text))
      if (frame.tag === TAG.READY) ready.push(frame.payload.upgradeId)
      if (frame.tag === TAG.RECONCILED) attached.push(frame.payload.open.map(({ ix }) => ix))
    }
  }
  const closed = new Promise((resolve) => ws.addEventListener('close', resolve))
  await new Promise((resolve, reject) => {
    ws.onopen = resolve
    ws.onclose = () => reject(new Error('The WebSocket closed before it opened'))
  })
  return {
    ws,
    texts,
    ready,
    attached,
    closed,
    send: (frames: Uint8Array<ArrayBuffer>[]) => ws.send(messageOf(frames)),
  }
}

/** Frames one past what a connection with two channels may have unhandled. */
const OVER_BACKLOG = WIRE_RECV_BACKLOG_BASE_FRAMES + 2 * CREDIT_MSG_WINDOW_MAX + 1

/** `onChannelPair()`'s two channels, attached at indexes 0 and 1 on a WebSocket through `origin` of a session of the
 *  test's own. */
async function openChannelPair(origin?: string) {
  const call = await fetch(`${getServerUrl()}/_telefunc`, {
    method: 'POST',
    headers: { 'x-telefunc-request': 'txt' },
    body: JSON.stringify({ file: '/pages/channel/MaxMemory.telefunc.ts', name: 'onChannelPair', args: [] }),
  })
  expect(call.ok).toBe(true)
  const { ids } = JSON.parse(await call.text()).ret as { ids: [string, string] }
  const sessionId = crypto.randomUUID()
  const first = await openWebSocket(origin)
  const open = ids.map((id, ix) => ({ id, ix, lastSeq: 0, initial: true as const }))
  first.send([encode.reconcile({ sessionId, attempt: 1, open })])
  await autoRetry(() => expect(first.attached).deep.equal([[0, 1]]))
  return { ids, sessionId, first }
}

/** `frames` as one WebSocket message. */
function messageOf(frames: Uint8Array<ArrayBuffer>[]): Uint8Array<ArrayBuffer> {
  const message = new Uint8Array(
    frames.reduce((bytes, frame) => bytes + lengthBytes(frame[0] as number) + frame.byteLength, 0),
  )
  let at = 0
  for (const [i, frame] of frames.entries()) at = writeMessageFrame(message, at, frame, i < frames.length - 1)
  return message.subarray(0, at)
}

/** What the server's channel memory holds, and the most it held since the last `openUnreadEventStream()` or
 *  `openChannelPair()`. */
async function channelMemory(): Promise<ChannelMemoryPeak & { total: number }> {
  await runServerAction('channelMemory')
  return JSON.parse(defined((await serverState()).channelMemory, 'channelMemory'))
}

/** The `config.channel.maxMemory` of the lanes that run this suite. */
const MAX_MEMORY = 2 * 1024 * 1024

// Run by the lanes whose server has the smallest `maxMemory`, 2 MiB.
function testMaxMemory(lane: LaneView) {
  // 1,200 KiB held, 700 KiB waiting for the page to confirm it, and 200 KiB that would carry both past 2 MiB.
  for (const kind of ['text', 'binary'] as const) {
    test(`channel: a ${kind} send nobody awaits that would carry what the server holds and what waits for room past maxMemory is refused, the one waiting arrives, and the channel stays open`, async () => {
      const channelId = await burstWhileOffline(`${kind}-past-memory`)
      await autoRetry(
        async () => {
          expect(await burstOf()).deep.include({ received: [0, 1], onClose: null })
        },
        { timeout: 30_000 },
      )
      expect((await serverState())[`wireBurst_${channelId}`]).toContain('config.channel.maxMemory')
      expectLog(sendRefusedWarning)
      const { held, heldWithWaiting, maxMemory } = await memoryPeakOf(channelId)
      expect(held).greaterThanOrEqual(1200 * 1024)
      expect(heldWithWaiting).greaterThanOrEqual(1900 * 1024)
      expect(heldWithWaiting).lessThanOrEqual(maxMemory)
    })
  }

  // 1 MiB queued on each of eight channels before their telefunction returns: on 2 MiB, one fits and a second doesn't.
  test('channel: sends queued before a telefunction returns count against maxMemory together: those past it are refused with ChannelOverflowError, and every channel stays open', async () => {
    await navigate(`${getServerUrl()}/channel`)
    await page.click('#channel-test-channels-queued')
    await autoRetry(
      async () => {
        const { queued, received, closed } = defined((await stateOf()).channelsQueued, 'channelsQueued')
        expect(received).deep.equal([['queued'], ...Array(7).fill([])])
        expect(queued).deep.equal(['delivered', ...Array(7).fill('ChannelOverflowError')])
        expect(closed).deep.equal(Array(8).fill(false))
      },
      { timeout: 30_000 },
    )
    expectLog(sendRefusedWarning)
  })

  // 500 tiny acknowledged sends wait on the server, then their 4 KiB answers come while the page is away: those past
  // maxMemory are refused, and the channel stays open.
  test("channel: acknowledged sends waiting for their answers each settle, those whose answers the server can't hold with ChannelOverflowError, and the channel stays open", async () => {
    await navigate(`${getServerUrl()}/channel`)
    await page.click('#channel-test-acks-waiting')
    await autoRetry(
      async () => {
        const acksWaiting = defined((await stateOf()).acksWaiting, 'acksWaiting')
        if ('error' in acksWaiting) throw new Error(acksWaiting.error)
        const { ended, started, settled, next } = acksWaiting
        expect(ended).toBe('open')
        expect(started).toBe(500)
        expect(settled.answered).greaterThan(0)
        expect(settled.ChannelOverflowError).greaterThan(0)
        expect((settled.answered ?? 0) + (settled.ChannelOverflowError ?? 0)).toBe(500)
        expect(next).toBe('answered next')
      },
      { timeout: 30_000 },
    )
  })

  // 10,000 of them: the server can't hold room for all their answers, so it closes the channel before running the rest.
  test('channel: more acknowledged sends waiting for their answers than the server can hold even refusals for close the channel with ChannelOverflowError', async () => {
    await navigate(`${getServerUrl()}/channel`)
    await page.click('#channel-test-acks-flood')
    await autoRetry(
      async () => {
        const acksWaiting = defined((await stateOf()).acksWaiting, 'acksWaiting')
        if ('error' in acksWaiting) throw new Error(acksWaiting.error)
        const { ended, started, settled } = acksWaiting
        expect(ended).toBe('ChannelOverflowError')
        expect(started).lessThan(10_000)
        expect(settled).deep.equal({ ChannelOverflowError: 10_000 })
      },
      { timeout: 30_000 },
    )
  })

  test('channel: a flood of empty sends to a channel no page attached to refuses those past maxMemory with ChannelOverflowError', async () => {
    await navigate(`${getServerUrl()}/channel`)
    await page.click('#channel-test-unattached-flood')

    await autoRetry(async () => {
      const state = await stateOf()
      expect(state.unattachedFlood?.text.ChannelOverflowError).greaterThan(0)
      expect(state.unattachedFlood?.binary.ChannelOverflowError).greaterThan(0)
    })
    expectLog(sendRefusedWarning)
  })

  test('channel: the byte cap refuses the send with the named error', async () => {
    await navigate(`${getServerUrl()}/channel`)
    await page.click('#channel-test-budgets')
    await autoRetry(async () => {
      const ids = JSON.parse(defined(await page.textContent('#channel-budgets-result'), '#channel-budgets-result'))
      const state = await serverState()
      expect(state[`budget_${ids.bytes}_credit`]).toBe('accepted')
      expect(state[`budget_${ids.bytes}`]).toContain('maxMemory')
    })
    expectLog(sendRefusedWarning)
  })

  test("channel: multi-byte text that fits a channel's limit to the byte is accepted, and one byte more is refused", async () => {
    await navigate(`${getServerUrl()}/channel`)
    await page.click('#channel-test-at-limit')
    await autoRetry(async () => {
      const state = await serverState()
      for (const kind of ['twoBytes', 'threeBytes', 'fourBytes']) {
        expect(state[`atLimit_${kind}_fits`]).toBe('accepted')
        expect(state[`atLimit_${kind}_over`]).toContain('maxMemory')
      }
    })
    expectLog(sendRefusedWarning)
  })

  test("channel: acknowledged sends made before the page attaches are refused once they pass maxMemory, and the rest are answered; a page's acknowledged send the server can't hold is refused with ChannelOverflowError and the channel stays open", async () => {
    await navigate(`${getServerUrl()}/channel`)
    await page.click('#channel-test-offline-budgets')
    await autoRetry(async () => {
      const { id, refused, next, isClosed } = JSON.parse(
        defined(await page.textContent('#channel-offline-budgets-result'), '#channel-offline-budgets-result'),
      )
      expect(refused).toBe('ChannelOverflowError')
      expect(next).toBe('answered next')
      expect(isClosed).toBe(false)
      const sends: string[] = JSON.parse((await serverState())[`offline_budget_${id}`] ?? '[]')
      expect(sends.slice(0, 2)).deep.equal(['answered', 'answered'])
      expect(sends[2]).toContain(
        'ChannelOverflowError: Send refused: the most for one channel, or config.channel.maxMemory',
      )
    })
    expectLog(sendRefusedWarning)
  })

  test('channel: an awaited message larger than maxMemory is refused, the channel stays open, and the next message reaches the page', async () => {
    await navigate(`${getServerUrl()}/channel`)
    await page.click('#channel-test-awaited-from-offline')
    await autoRetry(
      async () => {
        const result = defined((await stateOf()).awaitedFromOffline, 'awaitedFromOffline')
        expect(result.closeErr).toBe(null)
        expect(result.received).toBe(2)
        const sends: string[] = JSON.parse((await serverState())[`awaitedFromOffline_${result.channelId}`] ?? '[]')
        expect(sends[0]).toBe('sent')
        expect(sends[1]).toContain('config.channel.maxMemory')
        expect(sends[2]).toBe('sent')
      },
      { timeout: 30_000 },
    )
    expectLog(sendRefusedWarning)
  })

  // Three publishes of 4 MiB in one go: the wire has the first, and neither of the others fits beside it.
  test("channel: a broadcast the server can't hold even the newest message for closes with ChannelOverflowError", async () => {
    await navigate(`${getServerUrl()}/channel`)
    await page.click('#channel-test-broadcast-overflow')
    await autoRetry(
      async () => {
        const { received, closeErr } = defined((await stateOf()).broadcastOverflow, 'broadcastOverflow')
        expect(closeErr).toBe('ChannelOverflowError')
        expect(received).lessThan(3)
      },
      { timeout: 30_000 },
    )
  })

  // The page's own 20 publishes at once before its first attach, each its ordinal at the same size: only the newest
  // waits, so all 20 settle with one receipt and the server gets the last. Then the same 20 attached, on a link that
  // keeps up: each goes with a receipt of its own. Then 16 publishes of 256 KiB in one go to a lossy broadcast: each
  // one the wire hasn't taken goes as a newer one comes. Then the page's publish (17) is outstanding as its connection
  // drops, with 17 more published behind its receipt while it is away: only the newest of them is held. Then the page's
  // own 20 again, while it reconnects.
  test('channel: a client that falls behind a lossy broadcast skips to the newest, with a jump in info.seq, and stays open, and so does its own uplink', async () => {
    await navigate(`${getServerUrl()}/channel`)
    // The page is away while the server publishes: its reconnect waits its whole first delay.
    await reconnectAtFullDelay()
    await page.click('#channel-test-broadcast-behind')
    await autoRetry(
      async () => {
        const { seqsAhead, isClosed, receiptAhead, opening, attached, reconnected } = defined(
          (await stateOf()).broadcastBehind,
          'broadcastBehind',
        )
        const [burst, away] = [seqsAhead.filter((a: number) => a <= 16), seqsAhead.filter((a: number) => a > 17)]
        expect(burst.at(-1)).toBe(16)
        expect(burst.length).lessThan(16)
        expect(receiptAhead).toBe(17)
        expect(away).deep.equal([34])
        expect(opening).deep.equal({ receipts: 1, last: '19' })
        expect(attached).deep.equal({ receipts: 20, last: '219' })
        expect(reconnected.receipts).lessThan(20)
        expect(reconnected.last).toBe('119')
        expect(isClosed).toBe(false)
      },
      { timeout: 30_000 },
    )
  })

  // Two lossy broadcasts of one key whose page is away, with bodies of 1200 KiB: one fits the 2 MiB budget, two don't.
  // Each newer body replaces the one waiting before the server decides what it can hold, so neither closes.
  test("channel: a lossy broadcast whose client is away keeps its newest where it and the one before don't both fit the server's memory, for two subscribers sharing them", async () => {
    await navigate(`${getServerUrl()}/channel`)
    // The page is away while the server publishes: its reconnect waits its whole first delay.
    await reconnectAtFullDelay()
    await page.click('#channel-test-broadcast-away-shared')
    await autoRetry(
      async () => {
        const { received, firstBytes, closed } = defined((await stateOf()).broadcastAwayShared, 'broadcastAwayShared')
        expect(closed).deep.equal(['open', 'open'])
        expect(received).deep.equal([
          [1, 19, 20],
          [1, 19, 20],
        ])
        expect(firstBytes).deep.equal([
          [0, 0, 0],
          [0, 0, 0],
        ])
      },
      { timeout: 30_000 },
    )
  })

  // The same two without `lossy`, the second on a broadcast of its own: where its page would miss a message, it closes
  // instead, and the receipt behind the gap doesn't come either. Between them, three publishes and one past the
  // server's memory in the same turn: the gap is the fourth, so the page gets all three first.
  test('channel: a client that falls behind a broadcast gets every message up to the gap, then closes with ChannelOverflowError', async () => {
    await navigate(`${getServerUrl()}/channel`)
    // The page is away while the server publishes: its reconnect waits its whole first delay.
    await reconnectAtFullDelay()
    await page.click('#channel-test-broadcast-behind-closes')
    await autoRetry(
      async () => {
        const { seqsAhead, closeErr, pastMemory, across } = defined(
          (await stateOf()).broadcastBehindCloses,
          'broadcastBehindCloses',
        )
        expect(closeErr).toBe('ChannelOverflowError')
        expect(seqsAhead.length).lessThan(16)
        expect(seqsAhead).deep.equal(seqsAhead.map((_: number, i: number) => i + 1))
        expect(pastMemory).deep.equal({ seqsAhead: [1, 2, 3], closeErr: 'ChannelOverflowError' })
        expect(across).deep.equal({ publish: 'ChannelOverflowError', received: 0, closeErr: 'ChannelOverflowError' })
      },
      { timeout: 30_000 },
    )
  })

  test("channel: a broadcast publish larger than the server may hold closes its own key's subscriber with ChannelOverflowError, and another key's gets its next publish", async () => {
    await navigate(`${getServerUrl()}/channel`)
    await page.click('#channel-test-broadcast-keys')
    await autoRetry(
      async () => {
        expect(defined((await stateOf()).broadcastKeys, 'broadcastKeys')).deep.equal({
          publish: 'published',
          firstClosed: 'ChannelOverflowError',
          secondReceived: ['after the oversized publish'],
          secondClosed: false,
        })
      },
      { timeout: 30_000 },
    )
  })

  // The test's own WebSockets, whatever the page's transport: once, on the WebSocket lane.
  if (lane.channel === 'ws') {
    // On a WebSocket, whose messages the server takes whole: a batch POST's frames are handled one at a time.
    test("channel: a channel that sends past what the server holds unhandled ends alone with ChannelOverflowError, and its session's other channel attaches again on the next connection and goes on", async () => {
      try {
        const { ids, sessionId, first } = await openChannelPair()
        const [other, flooding] = ids
        first.send(Array.from({ length: OVER_BACKLOG }, (_, i) => encode.text(1, '0', i + 1)))
        await first.closed
        await autoRetry(async () => {
          expect((await serverState())[`channelPair_${flooding}`]).toBe('ChannelOverflowError')
        })

        const second = await openWebSocket()
        second.send([encode.reconcile({ sessionId, attempt: 2, open: [{ id: other, ix: 0, lastSeq: 0 }] })])
        await autoRetry(() => expect(second.attached).deep.equal([[0]]))
        second.send([encode.text(0, JSON.stringify('next'), 1)])
        await autoRetry(() => expect(second.texts).deep.equal(['back: next']))
        expect((await serverState())[`channelPair_${other}`]).toBe(undefined)
      } finally {
        closeWebSockets()
      }
    })

    test("channel: a flood of the connection's own frames past what the server holds unhandled ends its session, each of its channels with ChannelOverflowError", async () => {
      try {
        const { ids, first } = await openChannelPair()
        first.send(Array.from({ length: OVER_BACKLOG }, () => encode.ping()))
        await first.closed
        await autoRetry(async () => {
          const state = await serverState()
          expect(ids.map((id) => state[`channelPair_${id}`])).deep.equal([
            'ChannelOverflowError',
            'ChannelOverflowError',
          ])
        })
      } finally {
        closeWebSockets()
      }
    })

    // The page's link carries 1 B/s down: the PONGs the server answers its PINGs with wait on the server's socket.
    test("channel: a WebSocket that doesn't take what the server sends past maxMemory is dropped as a lost wire, the server lets go of what it held, and its channels attach again on the next connection and go on", async () => {
      const proxy = await startFaultyLink(getServerUrl())
      try {
        const { ids, sessionId, first } = await openChannelPair(proxy.url)
        const before = (await channelMemory()).total
        proxy.pace({ downBytesPerSecond: 1, upBytesPerSecond: 1_000_000, queueBytes: 1024 })
        let lost = false
        void first.closed.then(() => (lost = true))
        // Ten PINGs a message, which the server handles as they come, and keeps the wire's ping deadline.
        for (let round = 0; round < 500 && !lost; round++) {
          first.send(widePings(10))
          await sleep(20)
        }
        expect(lost).toBe(true)
        const { held, maxMemory } = await channelMemory()
        expect(held).greaterThan(maxMemory / 2)
        await autoRetry(async () => {
          expect((await channelMemory()).total).lessThanOrEqual(before)
        })

        const second = await openWebSocket()
        const open = ids.map((id, ix) => ({ id, ix, lastSeq: 0 }))
        second.send([encode.reconcile({ sessionId, attempt: 2, open })])
        await autoRetry(() => expect(second.attached).deep.equal([[0, 1]]))
        second.send([encode.text(0, JSON.stringify('next'), 1)])
        await autoRetry(() => expect(second.texts).deep.equal(['back: next']))
        const state = await serverState()
        expect(ids.map((id) => state[`channelPair_${id}`])).deep.equal([undefined, undefined])
      } finally {
        closeWebSockets()
        await proxy.close()
      }
    })

    test("channel: a BARRIER that names another session than its WebSocket's ends that WebSocket, and the other session's staged upgrade isn't committed and its channel goes on", async () => {
      try {
        const a = await openChannelPair()
        const b = await openChannelPair()
        const probe = await openWebSocket()
        const upgradeId = crypto.randomUUID()
        probe.send([encode.prepare({ upgradeId, sessionId: b.sessionId, attempt: 2 })])
        await autoRetry(() => expect(probe.ready).deep.equal([upgradeId]))

        const open = b.ids.map((id, ix) => ({ id, ix, lastSeq: 0 }))
        a.first.send([encode.barrier({ sessionId: b.sessionId, upgradeId, open })])
        await a.first.closed
        b.first.send([encode.text(0, JSON.stringify('still-open'), 1)])
        await autoRetry(() => expect(b.first.texts).deep.equal(['back: still-open']))
        expect(probe.attached).deep.equal([])
        const state = await serverState()
        expect(b.ids.map((id) => state[`channelPair_${id}`])).deep.equal([undefined, undefined])
      } finally {
        closeWebSockets()
      }
    })
  }

  test('channel: an upload skips the cancelled first file, streams the later files, and leaves room for an answer', async () => {
    await navigate(`${getServerUrl()}/channel`)
    await page.click('#channel-test-kept-upload')
    await autoRetry(
      async () => {
        const result = defined((await stateOf()).keptUpload, 'keptUpload')
        expect(result).deep.equal({
          next: 'hello',
          answer: `${512 * 1024} bytes`,
          second: 'bytes match',
          third: `read ${1536 * 1024} bytes`,
        })
      },
      { timeout: 30_000 },
    )
  })

  // Over SSE what the server sends a page waits in its event stream's response once the kernel's buffers are full.
  if (lane.channel === 'sse') {
    for (const count of [1, 4])
      test(`channel: ${count} pages that flood PINGs and read nothing of their event streams hold no more than maxMemory together and lose their wires, the server lets go of what they held a ping deadline later, and keeps their channels for their return`, async () => {
        const pages = await Promise.all(Array.from({ length: count }, openUnreadEventStream))
        const before = (await channelMemory()).total
        const answered = pages.map(() => true)
        for (let round = 0; round < 300 && answered.some(Boolean); round++) {
          for (const [i, each] of pages.entries()) if (answered[i]) answered[i] = (await each.pings()).status === 200
        }
        expect(answered).deep.equal(pages.map(() => false))
        const { held, maxMemory } = await channelMemory()
        expect(held).greaterThan(maxMemory / 2)
        expect(held).lessThanOrEqual(maxMemory)
        await sleep(pingDeadline(PING_INTERVAL_MS, CHANNEL_TRANSPORT.SSE) + 500)
        await autoRetry(async () => {
          expect((await channelMemory()).total).lessThanOrEqual(before)
        })
        // A lost wire's channels wait `reconnectTimeout` (60 s) for their page.
        expect(await Promise.all(pages.map((each) => each.ended()))).deep.equal(pages.map(() => undefined))
      })

    test('channel: a page that stops reading its event stream and catches up: the server lets go of the PONGs its event stream held for it', async () => {
      const each = await openUnreadEventStream()
      const before = (await channelMemory()).total
      let held = before
      // One PING at a time, so that the PONGs fill the kernel's buffers and then hold past 1 MiB, short of maxMemory.
      for (let round = 0; round < 200 && held - before <= 2 ** 20; round++) {
        expect((await each.pings(1)).status).toBe(200)
        held = (await channelMemory()).total
      }
      expect(held - before).greaterThan(2 ** 20)
      each.catchUp()
      await autoRetry(async () => {
        expect((await channelMemory()).total - before).lessThan((held - before) / 4)
      })
    })
  }

  // Each page's link carries 4 KB/s, so of 340 sends of 15 KiB to it next to nothing reaches the page: what the server
  // sends waits in its memory, or is refused.
  test('channel: four pages that read nothing of what the server sends them hold no more than maxMemory together on the server', async () => {
    const proxy = await startFaultyLink(getServerUrl())
    const browser = defined(page.context().browser(), 'the browser')
    const contexts = await Promise.all(Array.from({ length: 3 }, () => browser.newContext()))
    const pages = [page, ...(await Promise.all(contexts.map((context) => context.newPage())))]
    try {
      for (const each of pages) await each.goto(`${proxy.url}/channel`)
      for (const each of pages) await each.waitForSelector('#hydrated', { state: 'attached' })
      proxy.pace({ downBytesPerSecond: 4096, upBytesPerSecond: 1_000_000, queueBytes: 16 * 1024 })
      for (const each of pages) {
        await each.click('#channel-test-unread-sends')
        await autoRetry(
          async () => {
            const state = JSON.parse(defined(await each.textContent('#channel-state'), '#channel-state'))
            expect(state.unreadSends).deep.equal({ opened: true })
          },
          { timeout: 30_000 },
        )
      }
      await runServerAction('unreadSends')
      await sleep(3000)
      await runServerAction('unreadSendsPeak')
      const { held, maxMemory, outcomes } = JSON.parse(
        defined((await serverState()).unreadSendsPeak, 'the peak'),
      ) as ChannelMemoryPeak & { outcomes: Record<string, number>[] }
      expect(outcomes.length).toBe(4)
      expect(held).greaterThan(maxMemory / 2)
      expect(held).lessThanOrEqual(maxMemory)
      expectLog(sendRefusedWarning)
    } finally {
      for (const context of contexts) await context.close()
      await page.goto('about:blank')
      await proxy.close()
    }
    // Those pages are gone for good. Release the replay kept for their reconnect window.
    await runServerAction('unreadSendsGone')
  })
}
