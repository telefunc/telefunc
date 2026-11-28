export { testLossyCreditReconnect, testLossyCreditUpgrade }

import { autoRetry, expect, getServerUrl, test } from '@brillout/test-e2e'
import { CREDIT_WINDOW_INITIAL_BYTES, WIRE_VERSION } from '../../../../packages/telefunc/wire-protocol/constants'
import { SseEvents } from '../../../../packages/telefunc/wire-protocol/wire/SseEvents'
import { encodeSseRequest } from '../../../../packages/telefunc/wire-protocol/wire/envelope'
import { decode, encode, messageFrames, tookOf, withTook } from '../../../../packages/telefunc/wire-protocol/wire/frame'
import { TAG } from '../../../../packages/telefunc/wire-protocol/wire/tags'
import { defined, runServerAction } from '../../e2e-utils'

function testLossyCreditReconnect(transport: 'sse' | 'ws') {
  test(`channel: a replacement ${transport} wire refunds the superseded lossy send's credit`, async () => {
    const payloadBytes = 1152 * 1024
    const channel = await openLossyChannel(payloadBytes)
    const first = await (transport === 'sse' ? openSse(channel.attach) : openWs())
    try {
      if (transport === 'ws') await first.send(channel.attach)
      const { payload } = await first.take(TAG.RECONCILED)
      await sendSupersededPair(first, channel.action, payloadBytes)
      const replacement = channel.reopen(payload.sessionId)
      const next = await (transport === 'sse' ? openSse(replacement) : openWs())
      try {
        if (transport === 'ws') await next.send(replacement)
        expect((await next.take(TAG.RECONCILED)).payload.open.length).toBe(1)
        const newest = await next.take(TAG.BINARY)
        expect([newest.data.byteLength, newest.data[0], newest.data.at(-1)]).deep.equal([payloadBytes, 2, 2])
        await next.send(encode.window(0, 2 * CREDIT_WINDOW_INITIAL_BYTES, newest.seq))
        await channel.action('follow-up')
        expect((await next.take(TAG.TEXT)).text).toBe('"after-attach"')
      } finally {
        next.close()
      }
    } finally {
      first.close()
      await channel.action('page-left')
    }
  })
}

function testLossyCreditUpgrade() {
  test('channel: an SSE to WebSocket upgrade holds the newest lossy send until WINDOW', async () => {
    const payloadBytes = 2560 * 1024
    const channel = await openLossyChannel(payloadBytes)
    const sse = await openSse(channel.attach)
    const ws = await openWs()
    try {
      const { payload } = await sse.take(TAG.RECONCILED)
      const { sessionId } = payload
      const first = await sendSupersededPair(sse, channel.action, payloadBytes)
      const upgradeId = crypto.randomUUID()
      await ws.send(encode.prepare({ sessionId, upgradeId, attempt: 2 }))
      expect((await ws.take(TAG.READY)).payload.upgradeId).toBe(upgradeId)
      await sse.send(channel.barrier(sessionId, upgradeId))
      expect((await ws.take(TAG.RECONCILED)).payload.upgradeId).toBe(upgradeId)
      await sse.take(TAG.FIN)
      // A round trip on the new wire, with no WINDOW on either wire. Only the SSE wire sent frame 1.
      await ws.send(encode.ping())
      await ws.take(TAG.PONG)
      expect(ws.has(TAG.PUBLISH_TO) || ws.has(TAG.BINARY)).toBe(false)
      await ws.send(encode.window(0, 3 * CREDIT_WINDOW_INITIAL_BYTES, first.seq))
      const newest = await ws.take(TAG.BINARY)
      expect([newest.data.byteLength, newest.data[0], newest.data.at(-1)]).deep.equal([payloadBytes, 2, 2])
      await channel.action('follow-up')
      expect((await ws.take(TAG.TEXT)).text).toBe('"after-attach"')
    } finally {
      sse.close()
      ws.close()
      await channel.action('page-left')
    }
  })
}

async function openLossyChannel(payloadBytes: number) {
  const response = await fetch(`${getServerUrl()}/_telefunc`, {
    method: 'POST',
    headers: { 'x-telefunc-request': 'txt' },
    body: JSON.stringify({
      file: '/pages/channel/SmallPendingExtra.telefunc.ts',
      name: 'onLossyAttach',
      args: [payloadBytes],
    }),
  })
  expect(response.status).toBe(200)
  const { id } = JSON.parse(await response.text()).ret as { id: string }
  const open = { id, ix: 0, lastSeq: 0 }
  return {
    attach: encode.reconcile({ sessionId: crypto.randomUUID(), attempt: 1, open: [{ ...open, initial: true }] }),
    reopen: (sessionId: string) => encode.reconcile({ sessionId, attempt: 2, open: [{ ...open, lastSeq: 1 }] }),
    barrier: (sessionId: string, upgradeId: string) =>
      encode.barrier({ sessionId, upgradeId, open: [{ ...open, lastSeq: 1 }] }),
    action: (name: string) => runServerAction(`lossyAttach_${id}_${name}`),
  }
}

/** Let the transport take frame 1 without granting channel credit. The second send supersedes it. */
async function sendSupersededPair(
  wire: ReturnType<typeof frameInbox>,
  action: (name: string) => Promise<void>,
  payloadBytes: number,
) {
  await action('first')
  expect((await wire.take(TAG.TEXT)).text).toBe('"start"')
  const first = await wire.take(TAG.BINARY)
  expect([first.data.byteLength, first.data[0], first.data.at(-1)]).deep.equal([payloadBytes, 1, 1])
  await action('second')
  return first
}

type Frame = ReturnType<typeof decode>

function frameInbox() {
  const frames: Frame[] = []
  let pieces: Uint8Array | undefined
  let filled = 0
  const receive = (message: Uint8Array<ArrayBuffer>) => {
    for (const raw of messageFrames(message)) {
      const frame = decode(raw)
      if (frame.tag !== TAG.PIECE) {
        frames.push(frame)
        continue
      }
      if (frame.piece.byteLength === 0) continue
      pieces ??= new Uint8Array(frame.total)
      pieces.set(frame.piece, filled)
      filled += frame.piece.byteLength
      if (filled === frame.total) {
        frames.push(decode(pieces))
        pieces = undefined
        filled = 0
      }
    }
  }
  return {
    receive,
    has: (tag: Frame['tag']) => frames.some((frame) => frame.tag === tag),
    take: async <Tag extends Frame['tag']>(tag: Tag) => {
      const index = await autoRetry(() => {
        const index = frames.findIndex((frame) => frame.tag === tag)
        if (index < 0) throw new Error(`No wire frame with tag ${tag}`)
        return index
      })
      return frames.splice(index, 1)[0] as Extract<Frame, { tag: Tag }>
    },
  }
}

const wireUrl = () => new URL(`/_telefunc?wire=${WIRE_VERSION}`, getServerUrl())

async function openWs() {
  const url = wireUrl()
  url.protocol = url.protocol === 'https:' ? 'wss:' : 'ws:'
  const ws = new WebSocket(url)
  const inbox = frameInbox()
  let took = 0
  ws.binaryType = 'arraybuffer'
  ws.onmessage = ({ data }: MessageEvent<ArrayBuffer>) => {
    inbox.receive(new Uint8Array(data))
    took += data.byteLength
    // Confirm what the socket carried, separately from the channel's WINDOW.
    if (ws.readyState === WebSocket.OPEN) ws.send(encode.piecesAck(took, 0, 0))
  }
  await new Promise<void>((resolve, reject) => {
    ws.onopen = () => resolve()
    ws.onerror = () => reject(new Error('WebSocket failed to open'))
  })
  return {
    ...inbox,
    send: async (frame: Uint8Array<ArrayBuffer>) => {
      ws.send(tookOf(frame) === null ? frame : withTook(frame, took))
    },
    close: () => ws.close(),
  }
}

async function openSse(first: Uint8Array<ArrayBuffer>) {
  const connId = crypto.randomUUID()
  const abort = new AbortController()
  const post = (body: Blob) =>
    fetch(wireUrl(), { method: 'POST', headers: { 'x-telefunc-request': 'sse' }, body, signal: abort.signal })
  const response = await post(encodeSseRequest({ connId, streamResponse: true }, [first]))
  expect(response.status).toBe(200)
  const inbox = frameInbox()
  const reader = defined(response.body, 'SSE response').getReader()
  const events = new SseEvents()
  const read = async () => {
    try {
      for (;;) {
        const { value, done } = await reader.read()
        if (done) return
        events.push(value, inbox.receive)
      }
    } catch (error) {
      if (!abort.signal.aborted) throw error
    } finally {
      reader.releaseLock()
    }
  }
  const reading = read()
  void reading.catch(() => {})
  return {
    ...inbox,
    send: async (frame: Uint8Array<ArrayBuffer>) => {
      const answer = await post(encodeSseRequest({ connId }, [frame]))
      expect(answer.status).toBe(200)
      await answer.arrayBuffer()
    },
    close: () => abort.abort(),
  }
}
