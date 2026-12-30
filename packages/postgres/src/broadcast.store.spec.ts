import { describe, expect, it, vi } from 'vitest'
import postgres from 'postgres'
import postgres3 from 'postgres3'
import { config } from 'telefunc'
import { channel } from './Subscriptions.js'
import { backend, pool, ready, stores } from '../test/stores.js'
import { forwarder } from '../../redis/test/forwarder.js'

for (const { host, version } of stores) {
  describe(`Postgres ${version}`, () => {
    it('starts two servers on an empty database and keeps one order across text and binary', async () => {
      const app = pool(host)
      await app.query('drop schema if exists telefunc cascade')
      const a = backend(app)
      const b = backend(app)
      const key = "a'\\\0🐈"
      const text = { key, kind: 'text' } as const
      const binary = { key, kind: 'binary' } as const
      const got: unknown[] = []
      const listener = { deliver: (payload: unknown) => got.push(payload) }
      const other = b.subscribe(text, listener, 'remote')
      const here = a.subscribe(binary, listener, 'local')
      const bytes = new Uint8Array([0, 255])
      const first = a.publish(binary, bytes)
      bytes.fill(1)
      await ready(other)
      const next = await a.publish(text, 'one')
      expect(next.seq).toBeGreaterThan((await first).seq)
      await vi.waitFor(() => expect(got).toHaveLength(2))
      expect(got).toContainEqual(new Uint8Array([0, 255]))
      expect(got).toContain('one')
      expect(app.totalCount).toBe(app.idleCount)
      await here.unsubscribe()
      await other.unsubscribe()
    })

    it('releases the listener when the last subscription ends before LISTEN', async () => {
      const server = backend(pool(host))
      const listener = await server.connection.listen()
      const close = vi.spyOn(listener, 'close')
      const sub = server.subscribe({ key: 'cancel', kind: 'text' }, { deliver() {} }, 'here')
      await Promise.resolve()
      await sub.unsubscribe()
      await vi.waitFor(() => expect(close).toHaveBeenCalledOnce())
    })

    const options = { host, username: 'postgres', password: 'test' }
    for (const [name, client] of [
      ['postgres.js 3', () => postgres3({ ...options, transform: postgres3.camel })],
      ['postgres.js 4', () => postgres({ ...options, transform: postgres.camel })],
    ] as const) {
      it(`${name} delivers a burst once and in order without using the app's client`, async () => {
        const app = client()
        const server = backend(app)
        await app.end()
        const route = { key: crypto.randomUUID(), kind: 'text' } as const
        const seen: number[] = []
        const sub = server.subscribe(route, { deliver: (_, info) => seen.push(info.seq) }, 'here')
        const sent = await Promise.all(Array.from({ length: 600 }, (_, i) => server.publish(route, String(i))))
        await vi.waitFor(() => expect(seen).toEqual(sent.map((result) => result.seq)), 5000)
        expect(new Set(seen).size).toBe(600)
        await sub.unsubscribe()
      })
    }

    it('delivers past the replay budget to a connected subscriber and bounds waiting sends', async () => {
      const app = pool(host)
      const server = backend(app)
      const route = { key: crypto.randomUUID(), kind: 'text' } as const
      const seen: unknown[] = []
      const sub = server.subscribe(route, { deliver: (value) => seen.push(value) }, route.key)
      const large = 'x'.repeat(16000)
      try {
        await ready(sub)
        config.broadcast = { maxMemory: 10000, maxKeyMemory: 1000 }
        const sent = server.publish(route, large)
        await expect(server.publish(route, 'over')).rejects.toMatchObject({ name: 'ChannelOverflowError' })
        const { seq } = await sent
        await vi.waitFor(() => expect(seen).toEqual([large]))
        const row = await app.query(
          `select replay_until = sent_at as live from telefunc.messages
            where lane = (select id from telefunc.lanes where name = $1) and seq = $2`,
          [channel('broadcast', route.key), seq],
        )
        expect(row.rows).toEqual([{ live: true }])
      } finally {
        await sub.unsubscribe()
        config.broadcast = {}
      }
    })

    it('catches up before ready and reports a missing reliable message before the next one', async () => {
      const proxy = await forwarder()
      const key = crypto.randomUUID()
      const route = { key, kind: 'text' } as const
      const got: unknown[] = []
      config.broadcast = { onDeliveryLost: () => got.push('gap') }
      try {
        proxy.to(host, 5432)
        const subscriber = backend(pool('127.0.0.1', proxy.port))
        const app = pool(host)
        const sender = backend(app)
        const sub = subscriber.subscribe(route, { deliver: (value) => got.push(value) }, key)
        await ready(sub)
        sub.onStateChange((state) => got.push(state))
        proxy.to('')
        await vi.waitFor(() => expect(sub.state()).toBe('away'))
        await sender.publish(route, 'early')
        proxy.to(host, 5432)
        await vi.waitFor(() => expect(got).toEqual(['away', 'early', 'ready']), 5000)
        proxy.to('')
        await vi.waitFor(() => expect(sub.state()).toBe('away'))
        const missing = await sender.publish(route, 'missing')
        await app.query(
          'delete from telefunc.messages where lane = (select id from telefunc.lanes where name = $1) and seq = $2',
          [channel('broadcast', key), missing.seq],
        )
        await sender.publish(route, 'late')
        proxy.to(host, 5432)
        await vi.waitFor(() => expect(got.slice(3)).toEqual(['away', 'gap', 'gapped', 'late', 'ready']), 5000)
        await sub.unsubscribe()
      } finally {
        proxy.close()
        config.broadcast = {}
      }
    })
  })
}
