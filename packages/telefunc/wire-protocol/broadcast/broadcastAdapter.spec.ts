import { getEventListeners } from 'node:events'
import { afterEach, describe, expect, it } from 'vitest'
import { Broadcast, ServerBroadcast } from '../channel/server/ServerBroadcast.js'
import { ServerReplay } from '../channel/server/ServerReplay.js'
import { MemoryAccount } from '../channel/server/channelMemory.js'
import { ChannelOverflowError } from '../channel/channelErrors.js'
import { CHANNEL_HOLD_MAX_BYTES, WIRE_MAX_RAW_FRAME_BYTES } from '../constants.js'
import { ACK_STATUS, decode, encode, type ChannelFrame } from '../wire/frame.js'
import { TAG, WIRE_ERROR_CODE } from '../wire/tags.js'
import { IndexedPeer } from '../channel/server/IndexedPeer.js'
import { getBroadcastAdapter, _resetBroadcastAdapterForTesting, DefaultBroadcastAdapter } from './broadcastAdapter.js'
import type { BroadcastTransport, Listening } from './broadcastAdapter.js'

/** The adapter's subscription as the function that stops it. */
const stopOf = (subscription: Listening) => subscription.unsubscribe
import type { Unsubscribe } from '../channel/channel.js'
import { Ingress } from '../flowControl/Ingress.js'
import { getChannelMux } from '../channel/server/ChannelMux.js'

const previousBroadcastAdapter = getBroadcastAdapter()
afterEach(() => _resetBroadcastAdapterForTesting(previousBroadcastAdapter))

// ───────────────────────────────────────────────────────────────────────────
// In-process delivery — bug classes targeted: cross-key bleed, dropped
// subscribers, delivery reordering, self-echo loss, late-register and
// late-attach buffer correctness, error isolation between subscribers.
// ───────────────────────────────────────────────────────────────────────────

describe('keyed in-process broadcast', () => {
  it('delivers a published message to a sibling broadcast on the same key', () => {
    const sender = new ServerBroadcast<{ text: string }>({ key: 'room:basic' })
    const receiver = new ServerBroadcast<{ text: string }>({ key: 'room:basic' })
    sender._registerChannel(getChannelMux())
    receiver._registerChannel(getChannelMux())

    const received: Array<{ text: string }> = []
    receiver.subscribe((msg) => received.push(msg))
    sender.publish({ text: 'hello' })

    expect(received).toEqual([{ text: 'hello' }])
  })

  // The publisher's own subscribe must fire too — same instance is both pub and sub.
  // Catches a "skip-self" bug that excludes the source from delivery.
  it('delivers a published message to the source broadcast (self-echo)', () => {
    const broadcast = new ServerBroadcast<{ text: string }>({ key: 'room:self' })
    broadcast._registerChannel(getChannelMux())

    const received: Array<{ text: string }> = []
    broadcast.subscribe((msg) => received.push(msg))
    broadcast.publish({ text: 'hello' })

    expect(received).toEqual([{ text: 'hello' }])
  })

  // Catches a key-mixup where the adapter routes by reference instead of by key,
  // or strips the key prefix and ends up with a single global topic.
  it('isolates messages by key — publishing on key A does not reach key B subscribers', () => {
    const a = new ServerBroadcast<{ from: string }>({ key: 'room:A' })
    const b = new ServerBroadcast<{ from: string }>({ key: 'room:B' })
    a._registerChannel(getChannelMux())
    b._registerChannel(getChannelMux())

    const receivedA: Array<{ from: string }> = []
    const receivedB: Array<{ from: string }> = []
    a.subscribe((m) => receivedA.push(m))
    b.subscribe((m) => receivedB.push(m))

    a.publish({ from: 'A' })
    b.publish({ from: 'B' })

    expect(receivedA).toEqual([{ from: 'A' }])
    expect(receivedB).toEqual([{ from: 'B' }])
  })

  // 3-subscriber fan-out catches a subscriber-set bug that delivers to only the first
  // (or last) registered listener.
  it('fans out to every subscriber on the key', () => {
    const k = 'room:fanout'
    const pub = new ServerBroadcast<{ n: number }>({ key: k })
    const subA = new ServerBroadcast<{ n: number }>({ key: k })
    const subB = new ServerBroadcast<{ n: number }>({ key: k })
    const subC = new ServerBroadcast<{ n: number }>({ key: k })
    pub._registerChannel(getChannelMux())
    subA._registerChannel(getChannelMux())
    subB._registerChannel(getChannelMux())
    subC._registerChannel(getChannelMux())

    const log: Array<[string, number]> = []
    subA.subscribe((m) => log.push(['A', m.n]))
    subB.subscribe((m) => log.push(['B', m.n]))
    subC.subscribe((m) => log.push(['C', m.n]))

    pub.publish({ n: 1 })

    expect(log.sort()).toEqual([
      ['A', 1],
      ['B', 1],
      ['C', 1],
    ])
  })

  // Catches a reordering bug introduced by an async adapter that races publishes
  // (e.g. swapping `await publish(a)` with `await publish(b)` in flight).
  it('preserves publish order across multiple in-flight messages', () => {
    const sender = new ServerBroadcast<{ n: number }>({ key: 'room:order' })
    const receiver = new ServerBroadcast<{ n: number }>({ key: 'room:order' })
    sender._registerChannel(getChannelMux())
    receiver._registerChannel(getChannelMux())

    const seen: number[] = []
    receiver.subscribe((m) => seen.push(m.n))
    for (let i = 0; i < 5; i++) sender.publish({ n: i })

    expect(seen).toEqual([0, 1, 2, 3, 4])
  })

  // Common defensive bug: a single throwing subscriber takes down the whole fan-out.
  // ServerBroadcast must isolate per-subscriber errors so one bad listener doesn't
  // starve the rest.
  it('isolates subscriber errors — a throwing subscriber does not break others', () => {
    const broadcast = new ServerBroadcast<{ text: string }>({ key: 'room:err' })
    broadcast._registerChannel(getChannelMux())

    const goodReceived: string[] = []
    broadcast.subscribe(() => {
      throw new Error('bad subscriber')
    })
    broadcast.subscribe((m) => goodReceived.push(m.text))
    broadcast.subscribe(() => {
      throw new Error('also bad')
    })

    broadcast.publish({ text: 'hi' })

    expect(goodReceived).toEqual(['hi'])
  })

  // The unsubscribe handle returned by `subscribe()` is the only way for users to
  // detach a callback. A regression here causes silent listener leaks that look
  // like duplicate deliveries.
  it('subscribe() returns an unsubscribe that actually stops further delivery', () => {
    const broadcast = new ServerBroadcast<{ n: number }>({ key: 'room:unsub' })
    broadcast._registerChannel(getChannelMux())

    const seen: number[] = []
    const unsubscribe = broadcast.subscribe((m) => seen.push(m.n))

    broadcast.publish({ n: 1 })
    unsubscribe()
    broadcast.publish({ n: 2 })

    expect(seen).toEqual([1])
  })

  it('buffers wire frames until a peer attaches, then flushes them on attach', () => {
    const sender = new ServerBroadcast<{ text: string }>({ key: 'room:late-attach' })
    const receiver = new ServerBroadcast<{ text: string }>({ key: 'room:late-attach' })
    sender._registerChannel(getChannelMux())
    receiver._registerChannel(getChannelMux())
    receiver._dispatchFrame(decode(encode.want(7, { version: 1, text: true, binary: false })) as ChannelFrame)

    sender.publish({ text: 'hello' })

    const frames: Uint8Array[] = []
    receiver._attachPeer(
      new IndexedPeer({
        sender: {
          sendPublish(_index, _seq, frame) {
            frames.push(frame)
          },
          send() {},
          carry() {},
          rideMs: () => 0,
          bufferedAmount: () => 0,
          ingress: new Ingress({ sendReceipt() {}, touchTaskEnd() {} }),
          lossyTakes: () => true,
          lossyFallsBehind: () => false,
          wakeOnRoom() {},
          demand() {},
          waitingPublishes: () => 0,
          dropUngiven: () => 0,
          dropWaitingPublishes() {},
          dropWaitingFrom() {},
        },
        index: 7,
        replay: new ServerReplay(new MemoryAccount()),
      }),
      {},
    )

    expect(frames).toHaveLength(1)
  })

  it('a page reattaching for an end its replay had no room to keep gets END_NOT_KEPT', () => {
    const broadcast = new ServerBroadcast<{ text: string }>({ key: 'room:end-not-kept' })
    broadcast._registerChannel(getChannelMux())
    broadcast.abort()

    const frames: ChannelFrame[] = []
    broadcast._attachPeer(
      new IndexedPeer({
        sender: {
          sendPublish() {},
          send(frame) {
            frames.push(decode(frame) as ChannelFrame)
          },
          carry() {},
          rideMs: () => 0,
          bufferedAmount: () => 0,
          ingress: new Ingress({ sendReceipt() {}, touchTaskEnd() {} }),
          lossyTakes: () => true,
          lossyFallsBehind: () => false,
          wakeOnRoom() {},
          demand() {},
          waitingPublishes: () => 0,
          dropUngiven: () => 0,
          dropWaitingPublishes() {},
          dropWaitingFrom() {},
        },
        index: 7,
        replay: new ServerReplay(new MemoryAccount()),
      }),
      {},
      true,
    )

    expect(frames).toMatchObject([{ tag: TAG.ERROR, reason: WIRE_ERROR_CODE.END_NOT_KEPT }])
  })

  it('buffers keyed publishes that arrive before a sibling has registered yet', () => {
    const sender = new ServerBroadcast<{ text: string }>({ key: 'room:late-register' })
    const receiver = new ServerBroadcast<{ text: string }>({ key: 'room:late-register' })

    const received: Array<{ text: string }> = []
    receiver.subscribe((m) => received.push(m))
    // Note: no `_registerChannel()` calls here — exercises the "publish before register" path.

    sender.publish({ text: 'hello' })

    expect(received).toEqual([{ text: 'hello' }])
  })

  it('publish receipts are key-scoped and seq increments monotonically per key', async () => {
    const k1 = 'room:receipts:A'
    const k2 = 'room:receipts:B'
    const a = new ServerBroadcast<{ text: string }>({ key: k1 })
    const b = new ServerBroadcast<{ text: string }>({ key: k2 })
    a._registerChannel(getChannelMux())
    b._registerChannel(getChannelMux())

    const a1 = await a.publish({ text: 'a-one' })
    const a2 = await a.publish({ text: 'a-two' })
    const b1 = await b.publish({ text: 'b-one' })

    // Each receipt is keyed to its own topic.
    expect(a1.key).toBe(k1)
    expect(a2.key).toBe(k1)
    expect(b1.key).toBe(k2)
    expect(a2.seq).toBe(a1.seq + 1)
    expect(b1.seq).toBeGreaterThan(0)
    expect(typeof a1.timestamp).toBe('number')
  })
})

// Binary path — publishBinary/subscribeBinary roundtrip with high-bit bytes.
// Catches accidental string-coercion or UTF-8 transcoding of binary frames.
// ───────────────────────────────────────────────────────────────────────────

describe('binary in-process broadcast', () => {
  it('round-trips binary publishes preserving high-bit bytes', () => {
    const sender = new ServerBroadcast({ key: 'room:bin' })
    const receiver = new ServerBroadcast({ key: 'room:bin' })
    sender._registerChannel(getChannelMux())
    receiver._registerChannel(getChannelMux())

    const received: Uint8Array[] = []
    receiver.subscribeBinary((data) => received.push(data))
    sender.publishBinary(new Uint8Array([0x00, 0x7f, 0x80, 0xff]))

    expect(received).toHaveLength(1)
    expect(Array.from(received[0]!)).toEqual([0x00, 0x7f, 0x80, 0xff])
  })

  it('binary subscribers do NOT receive text publishes (and vice versa)', () => {
    const sender = new ServerBroadcast<{ text: string }>({ key: 'room:mixed' })
    const receiver = new ServerBroadcast<{ text: string }>({ key: 'room:mixed' })
    sender._registerChannel(getChannelMux())
    receiver._registerChannel(getChannelMux())

    const text: Array<{ text: string }> = []
    const bin: Uint8Array[] = []
    receiver.subscribe((m) => text.push(m))
    receiver.subscribeBinary((d) => bin.push(d))

    sender.publish({ text: 'just text' })
    sender.publishBinary(new Uint8Array([1, 2, 3]))

    expect(text).toEqual([{ text: 'just text' }])
    expect(bin).toHaveLength(1)
    expect(Array.from(bin[0]!)).toEqual([1, 2, 3])
  })
})

describe('a publish larger than a page reads', () => {
  it('throws before any subscriber gets it, text or binary, and one that fits goes on', () => {
    const key = 'room:too-large'
    const sender = new ServerBroadcast({ key })
    const receiver = new ServerBroadcast({ key })
    sender._registerChannel(getChannelMux())
    receiver._registerChannel(getChannelMux())
    const received: number[] = []
    receiver.subscribeBinary((data) => received.push(data.byteLength))
    receiver.subscribe(() => received.push(-1))

    // A binary publish's frame adds 23 bytes: 7 of header and 16 of info. A text one's adds at most 59: 7 of header and
    // 52 of info, and text gains its 2 JSON quotes.
    const tooLarge = new Uint8Array(WIRE_MAX_RAW_FRAME_BYTES - 22)
    const tooLong = 'x'.repeat(WIRE_MAX_RAW_FRAME_BYTES - 60)
    const message = `Channel message too large: ${WIRE_MAX_RAW_FRAME_BYTES + 1} bytes encoded`
    expect(() => sender.publishBinary(tooLarge)).toThrow(message)
    expect(() => sender.publish(tooLong)).toThrow(message)
    expect(() => Broadcast.publishBinary(key, tooLarge)).toThrow(message)
    expect(() => Broadcast.publish(key, tooLong)).toThrow(message)
    expect(received).toEqual([])

    sender.publishBinary(new Uint8Array(WIRE_MAX_RAW_FRAME_BYTES - 23))
    Broadcast.publishBinary(key, new Uint8Array(WIRE_MAX_RAW_FRAME_BYTES - 23))
    expect(received).toEqual([WIRE_MAX_RAW_FRAME_BYTES - 23, WIRE_MAX_RAW_FRAME_BYTES - 23])
  })
})

describe('a message the transport delivers inside listen()', () => {
  const KEY = 'room:inside-listen'
  /** A transport whose `listen()` delivers `replayed` to its key before it returns. */
  const deliveringInsideListen = (replayed = ['1']) => {
    let seq = 0
    let starts = 0
    let active = 0
    let inside = false
    let deliver: ((payload: string, info: { seq: number; timestamp: number }) => void) | undefined
    const send = (_key: string, payload: string) => {
      const sent = { seq: ++seq, timestamp: 1 }
      deliver?.(payload, sent)
      return sent
    }
    _resetBroadcastAdapterForTesting(
      new DefaultBroadcastAdapter({
        send,
        sendBinary: () => ({ seq: ++seq, timestamp: 1 }),
        listen: (key, onMessage) => {
          starts++
          active++
          deliver = onMessage
          inside = true
          for (const payload of replayed) send(key, payload)
          inside = false
          return () => {
            active--
            deliver = undefined
          }
        },
        listenBinary: () => () => {},
      }),
    )
    return { listening: () => active > 0, starts: () => starts, insideListen: () => inside }
  }
  const room = () => new ServerBroadcast<number>({ key: KEY })

  it('the subscriber hears it once listen() returned, before subscribe() returns', () => {
    const transport = deliveringInsideListen()
    const order: string[] = []
    const stop = Broadcast.subscribe<number>(KEY, (n) => order.push(transport.insideListen() ? `${n} inside` : `${n}`))
    order.push('subscribed')
    stop()
    expect(order).toEqual(['1', 'subscribed'])
  })

  it('where listen() then throws, no callback runs and nothing stays registered', () => {
    let starts = 0
    _resetBroadcastAdapterForTesting(
      new DefaultBroadcastAdapter({
        send: () => ({ seq: 1, timestamp: 1 }),
        sendBinary: () => ({ seq: 1, timestamp: 1 }),
        listen: (_key, onMessage) => {
          starts++
          onMessage('1', { seq: 1, timestamp: 1 })
          throw new Error('broker down')
        },
        listenBinary: () => () => {},
      }),
    )
    const { signal } = new AbortController()
    const heard: number[] = []
    const subscribe = () =>
      Broadcast.subscribe<number>(
        KEY,
        (n) => {
          heard.push(n)
          Broadcast.subscribe(KEY, () => {}, { signal })
        },
        { signal },
      )
    for (let i = 0; i < 20; i++) expect(subscribe).toThrow('broker down')
    expect({ heard, starts, abortListeners: getEventListeners(signal, 'abort').length }).toEqual({
      heard: [],
      starts: 20,
      abortListeners: 0,
    })
  })

  it('a publish from the first of the messages it delivered comes after the rest, as the broker sent them', () => {
    const sent: number[] = []
    let inside = false
    let disposals = 0
    let deliver: ((payload: string, info: { seq: number; timestamp: number }) => void) | undefined
    const send = (_key: string, payload: string) => {
      const info = { seq: sent.length + 1, timestamp: 1 }
      sent.push(info.seq)
      deliver?.(payload, info)
      return info
    }
    _resetBroadcastAdapterForTesting(
      new DefaultBroadcastAdapter({
        send,
        sendBinary: () => ({ seq: 0, timestamp: 1 }),
        listen: (key, onMessage) => {
          deliver = onMessage
          inside = true
          send(key, '1')
          send(key, '2')
          inside = false
          return () => {
            disposals++
            deliver = undefined
          }
        },
        listenBinary: () => () => {},
      }),
    )
    const heard: string[] = []
    const stop = Broadcast.subscribe<number>(KEY, (n) => {
      heard.push(inside ? `${n} inside` : `${n}`)
      if (n === 1) void Broadcast.publish(KEY, 3)
    })
    stop()
    expect({ sent, heard, disposals }).toEqual({ sent: [1, 2, 3], heard: ['1', '2', '3'], disposals: 1 })
  })

  it('a publish from one of them reaches only the subscribers there were when it was made', () => {
    let seq = 0
    let deliver: ((payload: string, info: { seq: number; timestamp: number }) => void) | undefined
    const send = (_key: string, payload: string) => {
      const info = { seq: ++seq, timestamp: 1 }
      deliver?.(payload, info)
      return info
    }
    _resetBroadcastAdapterForTesting(
      new DefaultBroadcastAdapter({
        send,
        sendBinary: () => ({ seq: 0, timestamp: 1 }),
        listen: (key, onMessage) => {
          deliver = onMessage
          send(key, '1')
          send(key, '2')
          return () => {
            deliver = undefined
          }
        },
        listenBinary: () => () => {},
      }),
    )
    const heard = { first: [] as number[], second: [] as number[] }
    const stops: (() => void)[] = []
    const first = (n: number) => {
      heard.first.push(n)
      if (n !== 1) return
      void Broadcast.publish(KEY, 3)
      stops.push(Broadcast.subscribe<number>(KEY, (n) => heard.second.push(n)))
      void Broadcast.publish(KEY, 4)
    }
    stops.push(Broadcast.subscribe<number>(KEY, first))
    void Broadcast.publish(KEY, 5)
    for (const stop of stops) stop()
    expect(heard).toEqual({ first: [1, 2, 3, 4, 5], second: [4, 5] })
  })

  it('a listener added on one of them hears only what is published after it', () => {
    const transport = deliveringInsideListen(['1', '2'])
    const heard = { first: [] as number[], second: [] as number[] }
    const broadcast = room()
    const stops: Unsubscribe[] = []
    const first = (n: number) => {
      heard.first.push(n)
      if (n === 1) stops.push(broadcast.subscribe((n) => heard.second.push(n)))
    }
    stops.push(broadcast.subscribe(first))
    void Broadcast.publish(KEY, 3)
    for (const stop of stops) stop()
    broadcast.abort()
    expect({ ...heard, listening: transport.listening() }).toEqual({ first: [1, 2, 3], second: [3], listening: false })
  })

  it('a subscriber that answers each of them without end makes subscribing throw, and nothing listens after', () => {
    let active = 0
    let sent = 0
    let deliver: ((payload: string, info: { seq: number; timestamp: number }) => void) | undefined
    const adapter = new DefaultBroadcastAdapter({
      send: (_key, payload) => {
        const info = { seq: ++sent, timestamp: 1 }
        // Ends the answers where nothing else does, so that subscribing returns.
        if (sent <= 20_000) deliver?.(payload, info)
        return info
      },
      sendBinary: () => ({ seq: 0, timestamp: 1 }),
      listen: (key, onMessage) => {
        active++
        deliver = onMessage
        if (key === KEY) onMessage('0', { seq: 0, timestamp: 1 })
        else for (let n = 1; n <= 10_001; n++) onMessage(`${n}`, { seq: n, timestamp: 1 })
        return () => {
          active--
          deliver = undefined
        }
      },
      listenBinary: () => () => {},
    })
    const answering = () => adapter.subscribe(KEY, (payload) => void adapter.publish(KEY, `${Number(payload) + 1}`))
    expect(answering).toThrow(ChannelOverflowError)
    expect(active).toBe(0)
    // A long history the broker replays is no chain of answers.
    let heard = 0
    adapter.subscribe('room:history', () => heard++).unsubscribe()
    expect({ heard, active }).toEqual({ heard: 10_001, active: 0 })
  })

  it('a subscriber that throws on it is not left subscribed', () => {
    let active = 0
    let deliver: ((payload: string, info: { seq: number; timestamp: number }) => void) | undefined
    const adapter = new DefaultBroadcastAdapter({
      send: (_key, payload) => {
        const info = { seq: 2, timestamp: 1 }
        deliver?.(payload, info)
        return info
      },
      sendBinary: () => ({ seq: 0, timestamp: 1 }),
      listen: (_key, onMessage) => {
        active++
        deliver = onMessage
        onMessage('1', { seq: 1, timestamp: 1 })
        return () => {
          active--
          deliver = undefined
        }
      },
      listenBinary: () => () => {},
    })
    const failing = () => {
      throw new Error('subscriber failed')
    }
    expect(() => adapter.subscribe(KEY, failing)).toThrow('subscriber failed')
    expect(active).toBe(0)
    const heard: string[] = []
    const { unsubscribe } = adapter.subscribe(KEY, (payload) => heard.push(payload))
    adapter.publish(KEY, '2')
    unsubscribe()
    expect({ heard, active }).toEqual({ heard: ['1', '2'], active: 0 })
  })

  it('past the hold limit, subscribing throws and nothing stays listening', () => {
    let starts = 0
    let stops = 0
    const adapter = new DefaultBroadcastAdapter({
      send: () => ({ seq: 0, timestamp: 1 }),
      sendBinary: () => ({ seq: 0, timestamp: 1 }),
      listen: () => () => {},
      listenBinary: (_key, onMessage) => {
        if (++starts === 1) {
          onMessage(new Uint8Array(1), { seq: 1, timestamp: 1 })
          onMessage(new Uint8Array(CHANNEL_HOLD_MAX_BYTES), { seq: 2, timestamp: 1 })
        }
        return () => {
          stops++
        }
      },
    })
    const heard: number[] = []
    expect(() => adapter.subscribeBinary(KEY, (_data, info) => heard.push(info.seq))).toThrow(ChannelOverflowError)
    expect({ heard, starts, stops }).toEqual({ heard: [], starts: 1, stops: 1 })
    adapter.subscribeBinary(KEY, () => {}).unsubscribe()
    expect({ starts, stops }).toEqual({ starts: 2, stops: 2 })
  })

  it('a listener that leaves as that message comes leaves nothing listening', () => {
    const transport = deliveringInsideListen()
    const leaving = new AbortController()
    room().subscribe(() => leaving.abort(), { signal: leaving.signal })
    expect({ starts: transport.starts(), listening: transport.listening() }).toEqual({ starts: 1, listening: false })
  })

  it('a listener its callback adds as that message comes shares the one start, and nothing listens after', async () => {
    const transport = deliveringInsideListen()
    const heard = { first: [] as number[], second: [] as number[] }
    const broadcast = room()
    const stops: Unsubscribe[] = []
    const first = (n: number) => {
      heard.first.push(n)
      if (heard.first.length === 1) stops.push(broadcast.subscribe((n) => heard.second.push(n)))
    }
    stops.push(broadcast.subscribe(first))
    await Promise.all(stops.map((stop) => stop.opened))
    await Broadcast.publish(KEY, 2)
    for (const stop of stops) stop()
    broadcast.abort()
    // Whether the second hears the message it was added on is delivery's to decide, not this case's.
    expect({
      first: heard.first,
      second: heard.second.filter((n) => n === 2),
      starts: transport.starts(),
      listening: transport.listening(),
    }).toEqual({ first: [1, 2], second: [2], starts: 1, listening: false })
  })

  /** A transport whose `listen()` and `listenBinary()` deliver three messages before they return, reusing one buffer
   *  and one info object for all of them. */
  const replayingInsideListen = () => {
    let active = 0
    const replay = <T>(
      onMessage: (payload: T, info: { seq: number; timestamp: number }) => void,
      payload: (n: number) => T,
    ) => {
      const info = { seq: 0, timestamp: 1 }
      for (const n of [1, 2, 3]) {
        info.seq = n
        onMessage(payload(n), info)
      }
      info.seq = 99
      active++
      return () => {
        active--
      }
    }
    const buffer = new Uint8Array(1)
    _resetBroadcastAdapterForTesting(
      new DefaultBroadcastAdapter({
        send: () => ({ seq: 1, timestamp: 1 }),
        sendBinary: () => ({ seq: 1, timestamp: 1 }),
        listen: (_key, onMessage) => replay(onMessage, (n) => JSON.stringify(n)),
        listenBinary: (_key, onMessage) => {
          const stop = replay(onMessage, (n) => {
            buffer[0] = n * 10
            return buffer
          })
          buffer[0] = 99
          return stop
        },
      }),
    )
    return { listening: () => active > 0 }
  }

  it('the subscriber gets the bytes and info it was sent, though the transport reuses them', () => {
    replayingInsideListen()
    const heard: string[] = []
    const stops = [
      Broadcast.subscribe<number>(KEY, (n, info) => heard.push(`${n}@${info.seq}`)),
      Broadcast.subscribeBinary(KEY, (data, info) => heard.push(`[${data[0]}]@${info.seq}`)),
    ]
    for (const stop of stops) stop()
    expect(heard).toEqual(['1@1', '2@2', '3@3', '[10]@1', '[20]@2', '[30]@3'])
  })

  it('a subscriber that aborts its signal on the first message hears no other, and nothing listens after', () => {
    const transport = replayingInsideListen()
    const heard: string[] = []
    const text = new AbortController()
    const onText = (n: number) => {
      heard.push(`${n}`)
      text.abort()
    }
    Broadcast.subscribe<number>(KEY, onText, { signal: text.signal })
    const binary = new AbortController()
    const onBinary = (data: Uint8Array) => {
      heard.push(`[${data[0]}]`)
      binary.abort()
    }
    Broadcast.subscribeBinary(KEY, onBinary, { signal: binary.signal })
    expect({
      heard,
      listening: transport.listening(),
      abortListeners: getEventListeners(text.signal, 'abort').length + getEventListeners(binary.signal, 'abort').length,
    }).toEqual({ heard: ['1', '[10]'], listening: false, abortListeners: 0 })
  })
})

describe('Broadcast disallows channel methods', () => {
  it.each([
    ['listen', (b: ServerBroadcast) => b.listen()],
    ['listenBinary', (b: ServerBroadcast) => b.listenBinary()],
    ['send', (b: ServerBroadcast) => b.send()],
    ['sendBinary', (b: ServerBroadcast) => b.sendBinary()],
  ])('calling %s() throws — not available on a Broadcast', (_name, call) => {
    const broadcast = new ServerBroadcast({ key: 'room:disallowed' })
    expect(() => call(broadcast)).toThrow()
  })
})

// ───────────────────────────────────────────────────────────────────────────
// Shield — the runtime gate that protects the server from untyped client
// publishes. The shield is wired via `[TELEFUNC_SHIELDS]` on the type;
// the runtime check lives in dispatchPublishAckReq.
// ───────────────────────────────────────────────────────────────────────────

describe('Broadcast shield validation', () => {
  it('rejects client publishes that fail the data shield with a SHIELD_ERROR ack', () => {
    const broadcast = new ServerBroadcast<{ text: string }>({ key: 'room:shield' })
    broadcast._validators.set('data', (value) => {
      const v = value as { text?: unknown }
      return typeof v?.text === 'string' ? true : 'expected { text: string }'
    })
    broadcast._registerChannel(getChannelMux())

    const frames: Uint8Array[] = []
    broadcast._attachPeer(
      new IndexedPeer({
        sender: {
          sendPublish(index, seq, body) {
            this.send(encode.publishTo(index, seq))
            this.send(body)
          },
          send: (frame) => {
            frames.push(frame)
          },
          carry() {},
          rideMs: () => 0,
          bufferedAmount: () => 0,
          ingress: new Ingress({ sendReceipt() {}, touchTaskEnd() {} }),
          lossyTakes: () => true,
          lossyFallsBehind: () => false,
          wakeOnRoom() {},
          demand() {},
          waitingPublishes: () => 0,
          dropUngiven: () => 0,
          dropWaitingPublishes() {},
          dropWaitingFrom() {},
        },
        index: 7,
        replay: new ServerReplay(new MemoryAccount()),
      }),
      {},
    )

    void broadcast._onPeerPublishAckReqMessage(JSON.stringify({ text: 42 }), 1)

    const ack = frames.map((f) => decode(f as Uint8Array<ArrayBuffer>)).find((d) => d.tag === TAG.ACK_RES)
    expect(ack).toBeDefined()
    if (ack?.tag !== TAG.ACK_RES) throw new Error('Expected ACK_RES')
    expect(ack.status).toBe(ACK_STATUS.SHIELD_ERROR)
    expect(ack.text).toBe('expected { text: string }')
  })

  // Shield rejection MUST short-circuit the publish — bad payloads should never reach
  // any subscriber, including the publisher's own self-echo.
  it('a shield-rejected publish is not delivered to subscribers', () => {
    const sender = new ServerBroadcast<{ text: string }>({ key: 'room:shield-drop' })
    const receiver = new ServerBroadcast<{ text: string }>({ key: 'room:shield-drop' })
    sender._registerChannel(getChannelMux())
    receiver._registerChannel(getChannelMux())

    sender._validators.set('data', () => 'always reject')

    const seen: Array<{ text: string }> = []
    receiver.subscribe((m) => seen.push(m))

    sender._attachPeer(
      new IndexedPeer({
        sender: {
          sendPublish() {},
          send: () => {},
          carry() {},
          rideMs: () => 0,
          bufferedAmount: () => 0,
          ingress: new Ingress({ sendReceipt() {}, touchTaskEnd() {} }),
          lossyTakes: () => true,
          lossyFallsBehind: () => false,
          wakeOnRoom() {},
          demand() {},
          waitingPublishes: () => 0,
          dropUngiven: () => 0,
          dropWaitingPublishes() {},
          dropWaitingFrom() {},
        },
        index: 7,
        replay: new ServerReplay(new MemoryAccount()),
      }),
      {},
    )
    void sender._onPeerPublishAckReqMessage(JSON.stringify({ text: 'malicious' }), 1)

    expect(seen).toEqual([])
  })
})

// ───────────────────────────────────────────────────────────────────────────
// DefaultBroadcastAdapter with a custom transport — multi-node behavior. Each
// node has its own DefaultBroadcastAdapter; the transport simulates the bus.
// Bug classes targeted: same-node echo causing double-delivery, cross-node
// delivery silently dropped, transport subscription leaks (no refcount).
// ───────────────────────────────────────────────────────────────────────────

describe('DefaultBroadcastAdapter — multi-node transport', () => {
  type TextListener = (payload: string, info: { seq: number; timestamp: number }) => void

  /** Synchronous-delivery bus for fast, deterministic tests. */
  function createMockTransport(): BroadcastTransport & { _listeners: Map<string, Set<TextListener>> } {
    const listeners = new Map<string, Set<TextListener>>()
    const seqs = new Map<string, number>()
    return {
      _listeners: listeners,
      send(key, payload) {
        const seq = (seqs.get(key) ?? 0) + 1
        seqs.set(key, seq)
        const timestamp = Date.now()
        const set = listeners.get(key)
        if (set) for (const cb of set) cb(payload, { seq, timestamp })
        return { seq, timestamp }
      },
      listen(key, onMessage) {
        let set = listeners.get(key)
        if (!set) {
          set = new Set()
          listeners.set(key, set)
        }
        set.add(onMessage)
        return () => listeners.delete(key)
      },
      sendBinary(_key, _payload) {
        return { seq: 0, timestamp: Date.now() }
      },
      listenBinary() {
        return () => {}
      },
    }
  }

  it('publishes go through the transport and locally-subscribed receivers see the message', async () => {
    const transport = createMockTransport()
    _resetBroadcastAdapterForTesting(new DefaultBroadcastAdapter(transport))
    const sender = new ServerBroadcast<{ text: string }>({ key: 'room:tx:basic' })
    const receiver = new ServerBroadcast<{ text: string }>({ key: 'room:tx:basic' })
    sender._registerChannel(getChannelMux())
    receiver._registerChannel(getChannelMux())

    const received: Array<{ text: string }> = []
    receiver.subscribe((m) => received.push(m))

    const receipt = await sender.publish({ text: 'hello' })

    expect(received).toEqual([{ text: 'hello' }])
    expect(receipt.seq).toBe(1)
    expect(typeof receipt.timestamp).toBe('number')
  })

  it('does not double-deliver when the transport echoes back to the publisher node', () => {
    const transport = createMockTransport()
    _resetBroadcastAdapterForTesting(new DefaultBroadcastAdapter(transport))
    const sender = new ServerBroadcast<{ text: string }>({ key: 'room:tx:echo' })
    const receiver = new ServerBroadcast<{ text: string }>({ key: 'room:tx:echo' })
    sender._registerChannel(getChannelMux())
    receiver._registerChannel(getChannelMux())

    const received: Array<{ text: string }> = []
    receiver.subscribe((m) => received.push(m))

    sender.publish({ text: 'hello' })

    expect(received).toEqual([{ text: 'hello' }])
  })

  it('cross-node: a publish from node1 reaches node2 subscribers via the shared transport', () => {
    const transport = createMockTransport()
    const node1 = new DefaultBroadcastAdapter(transport)
    const node2 = new DefaultBroadcastAdapter(transport)

    const received: string[] = []
    node2.subscribe('room:cross-node', (serialized) => received.push(serialized))
    node1.publish('room:cross-node', '{"text":"from-node1"}')

    expect(received).toEqual(['{"text":"from-node1"}'])
  })

  // Refcount: multiple local subscribers must share ONE transport subscription; the
  // upstream subscription must persist until the LAST local subscriber leaves. Otherwise
  // either the transport is over-subscribed (leak) or unsubscribed prematurely (loss).
  it('refcounts the transport subscription: holds while any local subscriber is attached', () => {
    const transport = createMockTransport()
    const adapter = new DefaultBroadcastAdapter(transport)

    const u1 = stopOf(adapter.subscribe('room:rc', () => {}))
    const u2 = stopOf(adapter.subscribe('room:rc', () => {}))
    expect(transport._listeners.get('room:rc')?.size).toBe(1) // exactly one upstream sub for both

    u1()
    expect(transport._listeners.has('room:rc')).toBe(true) // still subscribed for u2

    u2()
    expect(transport._listeners.has('room:rc')).toBe(false) // last out → upstream released
  })

  it('refcount survives sub→unsub→sub: the second subscribe re-establishes the upstream sub', () => {
    const transport = createMockTransport()
    const adapter = new DefaultBroadcastAdapter(transport)

    const u1 = stopOf(adapter.subscribe('room:rc-cycle', () => {}))
    u1()
    expect(transport._listeners.has('room:rc-cycle')).toBe(false)

    const received: string[] = []
    adapter.subscribe('room:rc-cycle', (s) => received.push(s))
    expect(transport._listeners.get('room:rc-cycle')?.size).toBe(1)

    adapter.publish('room:rc-cycle', 'after-resub')
    expect(received).toEqual(['after-resub'])
  })
})
