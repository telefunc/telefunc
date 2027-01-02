import { docker } from '../test/setup.js'
import { setTimeout as sleep } from 'node:timers/promises'
import { afterEach, describe, expect, inject, it, vi } from 'vitest'
import postgres from 'postgres'
import { config } from 'telefunc'
import { failure } from './Connection.js'
import { channel } from './Subscriptions.js'
import { forwarder } from '../../redis/test/forwarder.js'
import { backend, pool, ready, stores } from '../test/stores.js'

afterEach(() => {
  config.broadcast = {}
})

for (const { host, version } of stores) {
  describe(`Postgres ${version}`, () => {
    for (const direction of ['toStore', 'toClient'] as const) {
      it(`answers once when the connection drops with bytes held ${direction}`, async () => {
        const proxy = await forwarder()
        proxy.to(host, 5432)
        const route = { key: crypto.randomUUID(), kind: 'text' } as const
        const seen: number[] = []
        const sender = backend(pool('127.0.0.1', proxy.port))
        const receiver = backend(pool(host))
        const sub = receiver.subscribe(route, { deliver: (_, info) => seen.push(info.seq) }, route.key)
        try {
          await ready(sub)
          await sender.publish(route, 'first')
          await vi.waitFor(() => expect(seen).toHaveLength(1))
          proxy.hold(direction)
          const answer = sender.publish(route, 'second')
          await proxy.until(() => proxy.waiting(direction))
          if (direction === 'toClient') await vi.waitFor(() => expect(seen).toHaveLength(2))
          proxy.to('')
          proxy.flow(direction)
          await sleep(200)
          proxy.to(host, 5432)
          const second = await answer
          const last = await sender.publish(route, 'last')
          await vi.waitFor(() => expect(seen.slice(1)).toEqual([second.seq, last.seq]))
        } finally {
          await sub.unsubscribe()
          proxy.close()
        }
      })
    }

    it('expires waiting messages together across statements', async () => {
      const server = backend(pool(host))
      const route = { name: 'chat', channels: ['chat'], kind: 'text' as const, lossy: false }
      const query = vi.spyOn(server.connection, 'query').mockRejectedValueOnce(failure(null))
      const until = performance.now()
      const sends = Array.from({ length: 200 }, () => server.sends.send(route, 'hello', true, until))
      const results = await Promise.allSettled(sends)
      expect(results.every((result) => result.status === 'rejected')).toBe(true)
      expect(query).toHaveBeenCalledTimes(1)
    })

    it('sends what waits behind a publish that a busy Postgres refused', async () => {
      config.broadcast = { reconnectTimeout: 0 }
      const server = backend(pool(host))
      const busy = Object.assign(new Error('lock timeout'), { code: '55P03' })
      vi.spyOn(server.connection, 'query').mockRejectedValueOnce(failure(busy))
      const room = { name: 'chat', channels: ['chat'], kind: 'text' as const, lossy: false }
      const refused = server.sends.send(room, 'x'.repeat(1024 * 1024), true)
      const weather = server.publish({ key: 'weather', kind: 'text' }, 'sunny')
      await expect(refused).rejects.toMatchObject({ code: 'unavailable' })
      await expect(weather).resolves.toMatchObject({ seq: expect.any(Number) })
    })

    it('keeps the previous message in replay when Postgres refuses its replacement', async () => {
      config.broadcast = { maxKeyMemory: 2048 }
      const app = pool(host)
      const server = backend(app)
      const name = channel('broadcast', crypto.randomUUID())
      const route = { name, channels: [name], kind: 'text' as const, lossy: false }
      const text = 'x'.repeat(1500)
      await server.sends.send(route, text, true)
      vi.spyOn(server.connection, 'query').mockRejectedValueOnce(failure(null))
      const refused = server.sends.send(route, text, true, performance.now())
      const weather = server.publish({ key: 'weather', kind: 'text' }, 'sunny')
      await expect(refused).rejects.toMatchObject({ code: 'unreachable' })
      await weather
      const sql = 'select from telefunc.messages m join telefunc.lanes l on l.id = m.lane where l.name = $1'
      const replay = () => app.query(sql + ' and m.replay_until > m.sent_at', [name])
      expect((await replay()).rowCount).toBe(1)
      await server.sends.send(route, text, true)
      expect((await replay()).rowCount).toBe(1)
    })

    it('warns that a send left unanswered past the reconnect timeout may have gone out', async () => {
      const proxy = await forwarder()
      proxy.to(host, 5432)
      const route = { key: crypto.randomUUID(), kind: 'text' } as const
      const server = backend(pool('127.0.0.1', proxy.port))
      try {
        await server.publish(route, 'first')
        config.broadcast = { reconnectTimeout: 200 }
        proxy.hold('toClient')
        const sent = server.publish(route, 'held')
        const room = { name: 'chat', channels: ['chat'], kind: 'text' as const, lossy: false }
        const later = server.sends.send(room, 'later', true, performance.now() + 10_000)
        await proxy.until(() => proxy.waiting('toClient'))
        proxy.to('')
        await expect(sent).rejects.toMatchObject({
          message: expect.stringContaining('The message may have been sent:'),
        })
        proxy.to(host, 5432)
        proxy.flow('toClient')
        await expect(later).resolves.toHaveProperty('seq')
      } finally {
        proxy.close()
      }
    })

    it('refuses another format and a role without permission to create a schema', async () => {
      const admin = pool(host)
      await admin.query(
        'drop schema if exists telefunc cascade; create schema telefunc; create table telefunc.other (id int)',
      )
      const route = { key: 'denied', kind: 'text' } as const
      await expect(backend(admin).publish(route, '')).rejects.toMatchObject({ code: 'denied' })
      await admin.query('create table telefunc.migrations (id serial primary key, name text)')
      await expect(backend(admin).publish(route, '')).rejects.toMatchObject({ code: 'denied' })
      expect((await admin.query('select * from telefunc.migrations')).rows).toEqual([])
      await admin.query('drop schema telefunc cascade; create role "OrderService" login password \'test\'')
      await expect(backend(pool(host, 5432, 'OrderService')).publish(route, '')).rejects.toMatchObject({
        code: 'denied',
      })
      await admin.query('create schema telefunc authorization "OrderService"')
      await admin.query(
        'alter default privileges for role "OrderService" in schema telefunc grant select on tables to public',
      )
      await expect(backend(admin).publish(route, '')).rejects.toMatchObject({ code: 'denied' })
      const app = pool(host, 5432, 'OrderService')
      await backend(app).publish(route, 'ok')
      await backend(app).publish(route, 'again')
      await admin.query('drop schema telefunc cascade')
    })
  })
}

it('releases waiting publishes when a Postgres.js listener stops answering', async () => {
  const store = stores[0]
  if (!store) throw new Error('No database')
  const proxy = await forwarder()
  proxy.to(store.host, 5432)
  const app = postgres({ host: '127.0.0.1', port: proxy.port, user: 'postgres', password: 'test' })
  const server = backend(app)
  await app.end()
  const route = { key: 'held', kind: 'text' } as const
  async function stall() {
    config.broadcast = { reconnectTimeout: 500 }
    proxy.hold('toClient')
    server.subscribe(route, { deliver() {} }, 'waiting')
    const blocked = expect(server.publish(route, 'blocked')).rejects.toMatchObject({
      code: 'unreachable',
      message: expect.not.stringContaining('The message may have been sent:'),
    })
    const other = server.publish({ ...route, key: 'other' }, 'sunny').catch((error) => error)
    await blocked
    proxy.flow('toClient')
    expect(await other).toHaveProperty('seq')
    config.broadcast = {}
  }
  try {
    await stall()
    const active = server.subscribe({ ...route, key: 'active' }, { deliver() {} }, 'active')
    await ready(active)
    await stall()
    await vi.waitFor(() => expect(active.state()).toBe('ready'), 5000)
    await server.publish(route, 'back')
    await active.unsubscribe()
  } finally {
    proxy.close()
  }
}, 10_000)

it('refuses a transaction pool that does not keep a listening session', async () => {
  const store = stores.at(-1)
  if (!store) throw new Error('No Postgres store')
  const id = docker(
    'run',
    '-d',
    '--label',
    inject('postgresRun'),
    '-e',
    `DB_HOST=${store.host}`,
    '-e',
    'DB_NAME=postgres',
    '-e',
    'DB_USER=postgres',
    '-e',
    'DB_PASSWORD=test',
    '-e',
    'AUTH_TYPE=scram-sha-256',
    '-e',
    'POOL_MODE=transaction',
    '-e',
    'IGNORE_STARTUP_PARAMETERS=extra_float_digits,statement_timeout,options',
    'edoburu/pgbouncer:latest',
  )
  const host = docker('inspect', '--format', '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}', id)
  const app = pool(host)
  await vi.waitFor(async () => expect((await app.query('select 1')).rowCount).toBe(1), 10_000)
  const server = backend(app)
  await expect(server.publish({ key: 'pool', kind: 'text' }, 'test')).rejects.toMatchObject({ code: 'denied' })
})
