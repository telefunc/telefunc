import { setTimeout as sleep } from 'node:timers/promises'
import { describe, expect, it, vi } from 'vitest'
import pg from 'pg'
import postgres from 'postgres'
import postgres3 from 'postgres3'
import { config } from 'telefunc'
import { channel } from './Subscriptions.js'
import { backend, pool, ready, stores } from '../test/stores.js'
import { forwarder } from '../../redis/test/forwarder.js'

for (const { host, version } of stores) {
  describe(`Postgres ${version}`, () => {
    it('starts two servers on an empty database and keeps one order across text and binary', async () => {
      await pool(host).query('drop schema if exists telefunc cascade')
      const proxy = await forwarder()
      proxy.to(host, 5432)
      const settings = {
        user: 'postgres',
        password: 'test',
        binary: true,
        options: '-c default_transaction_isolation=serializable',
      }
      const app = new pg.Pool({ ...settings, host: '127.0.0.1', port: proxy.port })
      const remote = new pg.Pool({ ...settings, host })
      const reader = backend(app)
      const writer = backend(remote)
      await Promise.all([app.end(), remote.end()])
      const key = "a'\\\0🐈"
      const text = { key, kind: 'text' } as const
      const binary = { key, kind: 'binary' } as const
      const got: unknown[] = []
      const listener = { deliver: (payload: unknown) => got.push(payload) }
      const words = reader.subscribe(text, listener, 'page')
      const data = reader.subscribe(binary, listener, 'page')
      try {
        const bytes = new Uint8Array([0, 255])
        const first = reader.publish(binary, bytes)
        bytes.fill(1)
        const [receipt] = await Promise.all([first, writer.connection.listen(), ready(words), ready(data)])
        await vi.waitFor(() => expect(got).toEqual([new Uint8Array([0, 255])]))
        proxy.hold('toStore')
        const next = await writer.publish(text, 'one')
        expect(next.seq).toBe(receipt.seq + 1)
        await proxy.until(() => proxy.waiting('toStore'))
        await writer.publish(binary, bytes)
        await writer.publish(text, 'three')
        proxy.flow('toStore')
        await vi.waitFor(() => expect(got.slice(1)).toEqual(['one', bytes, 'three']))

        config.broadcast = { maxKeyMemory: 2048, onDeliveryLost: () => got.push('gap') }
        proxy.to('')
        await vi.waitFor(() => expect(words.state()).toBe('away'))
        await Promise.all([writer.publish(text, 'x'.repeat(4096)), writer.publish(binary, bytes)])
        proxy.to(host, 5432)
        await vi.waitFor(() => expect(data.state()).toBe('ready'), 5000)
        expect(got.slice(4)).toEqual(['gap', bytes])
      } finally {
        config.broadcast = {}
        await words.unsubscribe()
        await data.unsubscribe()
        proxy.close()
      }
    })

    it('releases the listener when the last subscription ends before LISTEN', async () => {
      const admin = pool(host)
      const server = backend(admin)
      const listener = await server.connection.listen()
      const pid = await listener.query<number>('select pg_backend_pid() as value')
      const sub = server.subscribe({ key: 'cancel', kind: 'text' }, { deliver() {} }, 'here')
      await Promise.resolve()
      await sub.unsubscribe()
      await vi.waitFor(async () => {
        expect((await admin.query('select from pg_stat_activity where pid = $1', [pid])).rowCount).toBe(0)
      })
    })

    const options = { host, username: 'postgres', password: 'test' }
    for (const [name, count, client] of [
      ['postgres.js 3', 1, () => postgres3({ ...options, transform: postgres3.camel })],
      ['postgres.js 4', 600, () => postgres({ ...options, transform: postgres.camel })],
    ] as const) {
      it(`uses ${name} settings to deliver ${count} messages in order`, async () => {
        const app = client()
        const server = backend(app)
        await app.end()
        const route = { key: crypto.randomUUID(), kind: 'text' } as const
        const seen: number[] = []
        const sub = server.subscribe(route, { deliver: (_, info) => seen.push(info.seq) }, 'here')
        const sent = await Promise.all(Array.from({ length: count }, (_, i) => server.publish(route, String(i))))
        await vi.waitFor(() => expect(seen).toEqual(sent.map((result) => result.seq)), 5000)
        expect(new Set(seen).size).toBe(count)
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
        await sent
        await vi.waitFor(() => expect(seen).toEqual([large]))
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
      config.broadcast = { maxKeyMemory: 2000, onDeliveryLost: () => got.push('gap') }
      try {
        proxy.to(host, 5432)
        const subscriber = backend(pool('127.0.0.1', proxy.port))
        const app = pool(host)
        const sender = backend(app)
        const sub = subscriber.subscribe(route, { deliver: (value) => got.push(value) }, key)
        await ready(sub)
        await sender.publish(route, 'x'.repeat(1800))
        await vi.waitFor(() => expect(got).toHaveLength(1))
        got.length = 0
        sub.onStateChange((state) => got.push(state))
        proxy.to('')
        await vi.waitFor(() => expect(sub.state()).toBe('away'))
        await sender.publish(route, 'early')
        proxy.to(host, 5432)
        await vi.waitFor(() => expect(got).toEqual(['away', 'early', 'ready']), 5000)
        proxy.hold('toStore')
        const missing = await sender.publish(route, 'missing')
        await proxy.until(() => proxy.waiting('toStore'))
        await app.query(
          'delete from telefunc.messages where lane = (select id from telefunc.lanes where name = $1) and seq = $2',
          [channel('broadcast', key), missing.seq],
        )
        await sender.publish(route, '\nnewer')
        await sender.publish(route, 'late')
        proxy.flow('toStore')
        await vi.waitFor(() => expect(got.slice(3)).toEqual(['gap', 'gapped', '\nnewer', 'late', 'ready']))
        await sub.unsubscribe()
      } finally {
        proxy.close()
        config.broadcast = {}
      }
    })
  })
}

it('reports a gap before reopening when even the lane expired during the outage', async () => {
  const store = stores[0]
  if (!store) throw new Error('No database')
  const proxy = await forwarder()
  const route = { key: crypto.randomUUID(), kind: 'text' } as const
  const seen: string[] = []
  config.broadcast = { reconnectTimeout: 5000, onDeliveryLost: () => seen.push('gap') }
  try {
    proxy.to(store.host, 5432)
    const app = pool(store.host)
    const reader = backend(pool('127.0.0.1', proxy.port))
    const sub = reader.subscribe(route, { deliver: (value) => seen.push(String(value)) }, route.key)
    await ready(sub)
    proxy.to('')
    await vi.waitFor(() => expect(sub.state()).toBe('away'))
    await backend(app).publish(route, 'missing')
    await sleep(30_000)
    const lane = [channel('broadcast', route.key)]
    await app.query('update telefunc.lanes set forget_at = 0 where name = $1', lane)
    await app.query('select telefunc.collect(100)')
    expect((await app.query('select from telefunc.lanes where name = $1', lane)).rowCount).toBe(0)
    proxy.to(store.host, 5432)
    await vi.waitFor(() => expect(sub.state()).toBe('ready'), 5000)
    expect(seen).toEqual(['gap'])
    await sub.unsubscribe()
  } finally {
    proxy.close()
    config.broadcast = {}
  }
}, 50_000)
