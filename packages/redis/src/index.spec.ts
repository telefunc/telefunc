import { describe, expect, it } from 'vitest'
import { Redis } from 'ioredis'
import { DefaultBroadcastAdapter } from 'telefunc'
import { RedisTransport } from './index.js'

// Fake `ioredis` — `defineCommand` + `duplicate()` + broadcast subscribe/dispatch. Lua
// execution emulated in TS so we exercise the adapter's call graph without a real Redis.

class FakeIoredis {
  /** `seqKey → counter` for the in-script `INCR`. */
  private readonly counters = new Map<string, number>()
  private readonly listeners: Array<(channel: Uint8Array, message: Uint8Array) => void> = []
  /** Mocked clock so tests can assert deterministic ts. */
  private clockMs = 1_700_000_000_000

  /** `keyPrefix`: as ioredis', prefixed to a command's keys and to no channel. */
  constructor(private readonly keyPrefix = '') {}

  setClock(ms: number): void {
    this.clockMs = ms
  }

  // `duplicate()` would normally allocate a new TCP connection; in the fake we
  // share state — there's only one in-memory Redis to emulate.
  duplicate(): this {
    return this
  }

  defineCommand(name: string, { numberOfKeys }: { numberOfKeys: number; lua: string }): void {
    ;(this as unknown as Record<string, (...args: unknown[]) => Promise<unknown>>)[name] = (
      ...args: unknown[]
    ): Promise<unknown> => {
      const keys = args.slice(0, numberOfKeys).map((key) => this.keyPrefix + String(key))
      // As Redis Cluster: a script's keys share one slot, hashed from their `{tag}`, or whole where it is empty.
      if (new Set(keys.map(slotInput)).size > 1) {
        return Promise.reject(new Error("CROSSSLOT Keys in request don't hash to the same slot"))
      }
      return Promise.resolve(this.runPublishScript([...keys, ...args.slice(numberOfKeys)]))
    }
  }

  async subscribe(..._channels: string[]): Promise<number> {
    return _channels.length
  }

  async unsubscribe(..._channels: string[]): Promise<number> {
    return 0
  }

  on(event: string, listener: (channel: Uint8Array, message: Uint8Array) => void): this {
    if (event === 'messageBuffer') this.listeners.push(listener)
    return this
  }

  off(): this {
    return this
  }

  // ── Private: emulate the Lua publish script's effect ─────────────────

  private runPublishScript(args: unknown[]): [number, number] {
    const [seqKey, channelKey, payload] = args as [string, string, Buffer]
    const seq = (this.counters.get(seqKey) ?? 0) + 1
    this.counters.set(seqKey, seq)
    const ts = this.clockMs
    const frame = encodeFrame(seq, ts, payload)
    const channelBytes = new TextEncoder().encode(channelKey)
    for (const cb of this.listeners) cb(channelBytes, frame)
    return [seq, ts]
  }
}

function slotInput(key: string): string {
  const open = key.indexOf('{')
  const close = key.indexOf('}', open + 1)
  return open !== -1 && close > open + 1 ? key.slice(open + 1, close) : key
}

function encodeFrame(seq: number, ts: number, payload: Uint8Array): Uint8Array {
  const HEADER = 16
  const out = new Uint8Array(HEADER + payload.byteLength)
  const view = new DataView(out.buffer)
  const seqHi = Math.floor(seq / 0x1_0000_0000)
  view.setUint32(0, seqHi, false)
  view.setUint32(4, seq - seqHi * 0x1_0000_0000, false)
  const tsHi = Math.floor(ts / 0x1_0000_0000)
  view.setUint32(8, tsHi, false)
  view.setUint32(12, ts - tsHi * 0x1_0000_0000, false)
  out.set(payload, HEADER)
  return out
}

// ───────────────────────────────────────────────────────────────────────────
// Spec
// ───────────────────────────────────────────────────────────────────────────

function newAdapter(keyPrefix?: string) {
  const fake = new FakeIoredis(keyPrefix)
  const adapter = new DefaultBroadcastAdapter(new RedisTransport({ redis: fake as unknown as Redis }))
  return { fake, adapter }
}

describe('Redis adapter — atomic publish via Lua', () => {
  it('returns the monotonic per-key seq and Redis-clock timestamp assigned by the script', async () => {
    const { fake, adapter } = newAdapter()
    fake.setClock(1_700_000_001_000)

    const first = await adapter.publish('room:a', 'hello')
    const second = await adapter.publish('room:a', 'world')

    expect(first).toMatchObject({ seq: 1, timestamp: 1_700_000_001_000 })
    expect(second).toMatchObject({ seq: 2, timestamp: 1_700_000_001_000 })
  })

  it('keeps separate seq counters per key', async () => {
    const { adapter } = newAdapter()

    const a1 = await adapter.publish('room:a', 'one')
    const b1 = await adapter.publish('room:b', 'one')
    const a2 = await adapter.publish('room:a', 'two')

    expect(a1.seq).toBe(1)
    expect(b1.seq).toBe(1)
    expect(a2.seq).toBe(2)
  })
})

describe('Redis adapter — live delivery', () => {
  it('decodes the binary header and UTF-8 payload for text subscribers with the same seq/timestamp the publisher saw', async () => {
    const { fake, adapter } = newAdapter()
    fake.setClock(1_700_000_002_000)

    const received: Array<{ payload: string; seq: number; timestamp: number }> = []
    adapter.subscribe('room:live', (payload, info) => received.push({ payload, ...info }))

    await adapter.publish('room:live', 'msg-1')
    await adapter.publish('room:live', 'msg-2')

    expect(received).toEqual([
      { payload: 'msg-1', seq: 1, timestamp: 1_700_000_002_000 },
      { payload: 'msg-2', seq: 2, timestamp: 1_700_000_002_000 },
    ])
  })

  it.each([
    ['a key that makes an empty Redis Cluster hash tag', '}room', undefined],
    ["a client with ioredis' keyPrefix", 'room:prefixed', 'app:'],
  ])('delivers on %s', async (_case, key, keyPrefix) => {
    const { adapter } = newAdapter(keyPrefix)

    const received: string[] = []
    adapter.subscribe(key, (payload) => received.push(payload))
    await adapter.publish(key, 'hello')

    expect(received).toEqual(['hello'])
  })
})

describe('Redis adapter — subscriber connection', () => {
  it("reports its errors to the client's own 'error' listeners", async () => {
    const redis = new Redis({ host: '127.0.0.1', port: 1, lazyConnect: true, retryStrategy: () => null })
    const errors: unknown[] = []
    redis.on('error', (err) => errors.push(err))
    const transport = new RedisTransport({ redis })

    const { unsubscribe, opened } = transport.listen('room:errors', () => {})
    await expect(opened).rejects.toThrow()
    unsubscribe()
    redis.disconnect()

    expect(errors).toMatchObject([{ code: 'ECONNREFUSED' }])
  })
})
