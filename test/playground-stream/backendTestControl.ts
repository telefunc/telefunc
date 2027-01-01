// The server's routes for the e2e tests of the backends (backendControl.ts calls them): what the shared Redis holds and
// the faults a test makes on it, the in-memory backend's faults, and rooms and broadcasts joined on each server.
export { mountBackendControl }

import type { Hono } from 'hono'
import IORedis, { type ChainableCommander, type Redis } from 'ioredis'
import { installRedis } from '@telefunc/redis'
import { Broadcast, BroadcastChannel } from 'telefunc'
import { Room, type LocalParticipant, type RoomMeta } from '@telefunc/room'
import { addBackendFault } from './failing-backend'
import { endOf } from './pages/endOf'
import { fieldOf, listOf, numberAt, numberOf, optionalFieldOf, present, textAt, textListOf } from '../checked'

type CrossInstanceRoomFixture = {
  room: Room
  participant: LocalParticipant
  /** Members joined with `join-many`. */
  others: LocalParticipant[]
  received: unknown[]
  /** Binary frames of the tracks this instance watches: `<track>:<member>:<first byte>`. */
  frames: string[]
  /** `join:<name>`, `leave:<name>:<err>` and `close` as this instance's view saw them, `demand:<track>:<wanted>` as
   *  a track of its member starts or stops being received. */
  events: string[]
  /** Latest presence observed via `room.onPresence()`, by member name. */
  presence: Record<string, Record<string, unknown>>
  stopPresence: (() => void) | null
  unsubscribe(): void
  /** Removes this instance's room listeners, or adds its event listeners again: its view stops or starts watching. */
  listen(on: boolean): void
}
type CrossInstanceBroadcastFixture = {
  channel: BroadcastChannel<unknown>
  received: unknown[]
  ordering: { seq: number; timestamp: number }[]
  unsubscribe(): void
}
type RedisSnapshot = { node: number; key: string; ttl: number; value: string }[]

const nameOf = (member: { meta: unknown }) => String(optionalFieldOf(member.meta, 'name'))

/** `instance`: this server's name in the stack; `redisNodes`: the Redis nodes the servers share. */
function mountBackendControl(
  app: Hono,
  { instance: INST, redisNodes }: { instance: string; redisNodes: () => Redis[] },
) {
  const crossInstanceRooms = new Map<string, CrossInstanceRoomFixture>()
  const crossInstanceBroadcasts = new Map<string, CrossInstanceBroadcastFixture>()

  // Test-only: drops every connection to the shared Redis, as a failover or a network cut does, and reads what it holds.
  app.post('/api/redis/drop-connections', async (c) => {
    let dropped = 0
    for (const node of redisNodes()) {
      const own = await node.client('ID')
      const clients = String(await node.client('LIST'))
      for (const [, id] of clients.matchAll(/^id=(\d+)/gm)) {
        if (Number(id) !== own) dropped += Number(await node.client('KILL', 'ID', present(id, 'a client id')))
      }
    }
    return c.json({ dropped })
  })
  app.get('/api/redis/channels', async (c) => {
    const channels = new Set<string>()
    for (const node of redisNodes()) {
      for (const channel of await node.pubsub('CHANNELS', c.req.query('pattern') ?? '*')) channels.add(String(channel))
    }
    return c.json({ channels: [...channels] })
  })
  app.get('/api/redis/keys', async (c) => {
    const keys: { key: string; ttl: number }[] = []
    for (const node of redisNodes()) {
      for await (const batch of node.scanStream({ match: c.req.query('pattern') ?? '*', count: 1000 })) {
        for (const key of textListOf(batch)) keys.push({ key, ttl: await node.pttl(key) })
      }
    }
    return c.json({ keys })
  })

  // Redis Cluster: moves the slot of `key` to another master one key at a time, as `redis-cli --cluster reshard` does.
  app.post('/api/redis/move-slot', async (c) => {
    const masters = redisNodes()
    const first = present(masters[0], 'a Redis master')
    const slot = Number(await first.call('CLUSTER', 'KEYSLOT', present(c.req.query('key'), 'the key query parameter')))
    const ids = await Promise.all(masters.map(async (node) => String(await node.call('CLUSTER', 'MYID'))))
    const owners = String(await first.call('CLUSTER', 'NODES'))
      .split('\n')
      .map((line) => line.split(' '))
      .filter((fields) => fields[2]?.includes('master'))
    const ownsSlot = (fields: string[]) =>
      fields.slice(8).some((range) => {
        const [from, to] = range.split('-').map(Number)
        const start = present(from, 'a slot range')
        return start <= slot && slot <= (to ?? start)
      })
    const sourceId = present(owners.find(ownsSlot)?.[0], "the slot's master")
    const source = present(masters[ids.indexOf(sourceId)], "the slot's master's client")
    const targetId = present(
      ids.find((id) => id !== sourceId),
      'another master',
    )
    const target = present(masters[ids.indexOf(targetId)], "the other master's client")
    const address = owners.find((fields) => fields[0] === targetId)?.[1]?.split('@')[0]
    const [host, port] = present(address, "the other master's address").split(':')
    await target.call('CLUSTER', 'SETSLOT', slot, 'IMPORTING', sourceId)
    await source.call('CLUSTER', 'SETSLOT', slot, 'MIGRATING', targetId)
    let moved = 0
    for (;;) {
      const keys = textListOf(await source.call('CLUSTER', 'GETKEYSINSLOT', slot, 1))
      if (keys.length === 0) break
      await source.call('MIGRATE', present(host, 'a host'), present(port, 'a port'), '', 0, 5000, 'KEYS', ...keys)
      moved += keys.length
      await new Promise((resolve) => setTimeout(resolve, 20))
    }
    for (const node of masters) await node.call('CLUSTER', 'SETSLOT', slot, 'NODE', targetId)
    return c.json({ moved })
  })

  // Calls installRedis() again with a client for database `db`, as a module evaluated again does; answers its error.
  app.post('/api/redis/install-again', async (c) => {
    const client = new IORedis(`${process.env.REDIS_URL}/${c.req.query('db')}`)
    try {
      installRedis(client)
      return c.json({ error: null })
    } catch (error) {
      return c.json({ error: String(error) })
    } finally {
      client.disconnect()
    }
  })

  // A snapshot of every key; restoring it rewinds Redis as a failover onto a replica that missed the writes since does.
  // Keys with one hash tag are read and written in one transaction, as Telefunc's scripts write them: the server still
  // runs, and what one of its scripts wrote is there as a whole or not at all.
  app.get('/api/redis/snapshot', async (c) => {
    const snapshot: RedisSnapshot = []
    for (const [node, client] of redisNodes().entries()) {
      for (const keys of byHashTag(await allKeys(client))) {
        const read = client.multi()
        for (const key of keys) read.dumpBuffer(key).pttl(key)
        const replies = await runTransaction(read)
        keys.forEach((key, i) => {
          const value = replies[2 * i]
          if (Buffer.isBuffer(value)) {
            snapshot.push({ node, key, ttl: Math.max(0, Number(replies[2 * i + 1])), value: value.toString('base64') })
          }
        })
      }
    }
    return c.json({ snapshot })
  })
  app.post('/api/redis/restore', async (c) => {
    const snapshot: RedisSnapshot = listOf(fieldOf(await c.req.json(), 'snapshot')).map((entry) => ({
      node: numberAt(entry, 'node'),
      key: textAt(entry, 'key'),
      ttl: numberAt(entry, 'ttl'),
      value: textAt(entry, 'value'),
    }))
    for (const [node, client] of redisNodes().entries()) {
      const kept = new Map(snapshot.filter((entry) => entry.node === node).map((entry) => [entry.key, entry]))
      for (const keys of byHashTag([...new Set([...(await allKeys(client)), ...kept.keys()])])) {
        const write = client.multi().del(...keys)
        for (const key of keys) {
          const entry = kept.get(key)
          if (entry) write.restore(key, entry.ttl, Buffer.from(entry.value, 'base64'))
        }
        await runTransaction(write)
      }
    }
    return c.json({ ok: true })
  })

  // `name` names this instance's member (default: the instance); `departureTimeout` applies to a room it creates.
  app.post('/api/room-cross-instance/join', async (c) => {
    const roomId = c.req.query('roomId')
    if (!roomId) return c.json({ ok: false, reason: 'missing roomId' }, 400)
    if (crossInstanceRooms.has(roomId)) return c.json({ ok: true, instance: INST })

    const departureTimeout = c.req.query('departureTimeout')
    const room = await Room.getOrCreate(roomId, {
      meta: { purpose: 'cross-instance-e2e' },
      ...(departureTimeout ? { departureTimeout: Number(departureTimeout) } : {}),
    })
    const events: string[] = []
    const listeners = () => [
      room.onJoin((member) => events.push(`join:${nameOf(member)}`)),
      room.onLeave((member, err) => events.push(`leave:${nameOf(member)}:${endOf(err)}`)),
      room.onClose(() => events.push('close')),
    ]
    let removers = listeners()
    const participant = await room.join({ meta: { instance: INST, name: c.req.query('name') ?? INST } })
    let demanded = new Set<string>()
    participant.onChange(() => {
      const now = new Set(participant.demand.map(({ track }) => track))
      for (const track of now) if (!demanded.has(track)) events.push(`demand:${track}:true`)
      for (const track of demanded) if (!now.has(track)) events.push(`demand:${track}:false`)
      demanded = now
    })
    const received: unknown[] = []
    const readiness = crypto.randomUUID()
    const { promise: subscribed, resolve } = Promise.withResolvers<void>()
    const unsubscribe = room.subscribe((data) => {
      if (data === readiness) resolve()
      else received.push(data)
    })
    // `subscribe()` becomes active asynchronously: once this instance's own publish arrives, other instances' publishes do too.
    await participant.publish(readiness)
    await subscribed
    removers.push(unsubscribe)
    const listen = (on: boolean) => {
      for (const remove of removers) remove()
      removers = on ? listeners() : []
    }
    crossInstanceRooms.set(roomId, {
      room,
      participant,
      others: [],
      received,
      frames: [],
      events,
      presence: {},
      stopPresence: null,
      unsubscribe,
      listen,
    })
    return c.json({ ok: true, instance: INST })
  })

  app.post('/api/room-cross-instance/publish', async (c) => {
    const roomId = c.req.query('roomId')
    const fixture = roomId ? crossInstanceRooms.get(roomId) : undefined
    if (!fixture) return c.json({ ok: false, reason: 'room fixture not joined on this instance' }, 404)
    await fixture.participant.publish(await c.req.json(), { retain: c.req.query('retain') === 'true' })
    return c.json({ ok: true, instance: INST })
  })

  // Publishes `from` and the `count - 1` numbers after it at once, as text and as one-byte frames on `track`.
  app.post('/api/room-cross-instance/publish-many', async (c) => {
    const roomId = c.req.query('roomId')
    const fixture = roomId ? crossInstanceRooms.get(roomId) : undefined
    if (!fixture) return c.json({ ok: false, reason: 'room fixture not joined on this instance' }, 404)
    const from = Number(c.req.query('from'))
    const commits: Promise<unknown>[] = []
    for (let n = from; n < from + Number(c.req.query('count')); n++) {
      commits.push(fixture.participant.publish(n))
      commits.push(
        fixture.participant.publishBinary(new Uint8Array([n % 256]), {
          track: present(c.req.query('track'), 'the track query parameter'),
        }),
      )
    }
    await Promise.all(commits)
    return c.json({ ok: true, instance: INST })
  })

  // Publishes a one-byte frame, the body's number, on `track`.
  app.post('/api/room-cross-instance/publish-binary', async (c) => {
    const roomId = c.req.query('roomId')
    const fixture = roomId ? crossInstanceRooms.get(roomId) : undefined
    if (!fixture) return c.json({ ok: false, reason: 'room fixture not joined on this instance' }, 404)
    const track = present(c.req.query('track'), 'the track query parameter')
    await fixture.participant.publishBinary(new Uint8Array([await c.req.json()]), {
      track,
      retain: c.req.query('retain') === 'true',
    })
    return c.json({ ok: true, instance: INST })
  })

  // Watches every member's frames on `track`.
  app.post('/api/room-cross-instance/watch', async (c) => {
    const roomId = c.req.query('roomId')
    const fixture = roomId ? crossInstanceRooms.get(roomId) : undefined
    if (!fixture) return c.json({ ok: false, reason: 'room fixture not joined on this instance' }, 404)
    const track = present(c.req.query('track'), 'the track query parameter')
    fixture.room.subscribeBinary((data, { from }) => fixture.frames.push(`${track}:${nameOf(from)}:${data[0]}`), {
      track,
    })
    return c.json({ ok: true, instance: INST })
  })

  // Joins `count` more members at once, named `<name><i>`.
  app.post('/api/room-cross-instance/join-many', async (c) => {
    const roomId = c.req.query('roomId')
    const fixture = roomId ? crossInstanceRooms.get(roomId) : undefined
    if (!fixture) return c.json({ ok: false, reason: 'room fixture not joined on this instance' }, 404)
    const name = present(c.req.query('name'), 'the name query parameter')
    const joined = await Promise.all(
      Array.from({ length: Number(c.req.query('count')) }, (_, i) =>
        fixture.room.join({ meta: { instance: INST, name: `${name}${i}` } }),
      ),
    )
    fixture.others.push(...joined)
    return c.json({ ok: true, instance: INST, joined: joined.length })
  })

  // This instance's member leaves; its view stays.
  app.post('/api/room-cross-instance/member-leave', async (c) => {
    const roomId = c.req.query('roomId')
    const fixture = roomId ? crossInstanceRooms.get(roomId) : undefined
    if (!fixture) return c.json({ ok: false, reason: 'room fixture not joined on this instance' }, 404)
    await fixture.participant.leave()
    return c.json({ ok: true, instance: INST })
  })

  // `on=false`: this instance's view stops watching the room (its member left before); `on=true`: it watches again.
  app.post('/api/room-cross-instance/listen', (c) => {
    const roomId = c.req.query('roomId')
    const fixture = roomId ? crossInstanceRooms.get(roomId) : undefined
    if (!fixture) return c.json({ ok: false, reason: 'room fixture not joined on this instance' }, 404)
    fixture.listen(c.req.query('on') === 'true')
    return c.json({ ok: true, instance: INST })
  })

  app.post('/api/room-cross-instance/close', async (c) => {
    const roomId = c.req.query('roomId')
    if (!roomId) return c.json({ ok: false, reason: 'missing roomId' }, 400)
    await Room.close(roomId)
    return c.json({ ok: true, instance: INST })
  })

  // Merges the body into this instance's member's meta, or into the room's with `target=room`.
  app.post('/api/room-cross-instance/meta', async (c) => {
    const roomId = c.req.query('roomId')
    const fixture = roomId ? crossInstanceRooms.get(roomId) : undefined
    if (!roomId || !fixture) return c.json({ ok: false, reason: 'room fixture not joined on this instance' }, 404)
    const attributes = await c.req.json<RoomMeta>()
    if (c.req.query('target') === 'room') await Room.updateMeta(roomId, attributes)
    else await fixture.participant.updateMeta(attributes)
    return c.json({ ok: true, instance: INST })
  })

  app.post('/api/room-cross-instance/presence', async (c) => {
    const fixture = crossInstanceRooms.get(c.req.query('roomId') ?? '')
    if (!fixture) {
      return c.json({ ok: false, reason: 'room fixture not joined on this instance' }, 404)
    }
    fixture.participant.setPresence(await c.req.json())
    return c.json({ ok: true, instance: INST })
  })

  app.get('/api/room-cross-instance/presence', (c) => {
    const fixture = crossInstanceRooms.get(c.req.query('roomId') ?? '')
    if (!fixture) {
      return c.json({ ok: false, reason: 'room fixture not joined on this instance' }, 404)
    }
    fixture.stopPresence ??= fixture.room.onPresence((list) => {
      fixture.presence = {}
      for (const { participant, state } of list) fixture.presence[nameOf(participant)] = state
    })
    return c.json({ ok: true, instance: INST, presence: fixture.presence })
  })

  app.get('/api/room-cross-instance/received', (c) => {
    const roomId = c.req.query('roomId')
    const fixture = roomId ? crossInstanceRooms.get(roomId) : undefined
    if (!fixture) return c.json({ ok: false, reason: 'room fixture not joined on this instance' }, 404)
    return c.json({ ok: true, instance: INST, received: fixture.received })
  })

  // What this instance's view shows, by member name, beside the members the store holds.
  app.get('/api/room-cross-instance/view', async (c) => {
    const roomId = c.req.query('roomId')
    const fixture = roomId ? crossInstanceRooms.get(roomId) : undefined
    if (!fixture) return c.json({ ok: false, reason: 'room fixture not joined on this instance' }, 404)
    const participants = fixture.room.isClosed ? [] : fixture.room.getParticipants()
    const members = Object.fromEntries(participants.map((member) => [nameOf(member), member.meta]))
    // A room the store closed before this view saw it holds no members.
    const inStore = await Room.getParticipants(fixture.room.id).catch(() => [])
    const stored = Object.fromEntries(inStore.map((member) => [nameOf(member), member.meta]))
    return c.json({
      ok: true,
      instance: INST,
      count: fixture.room.count,
      members,
      stored,
      meta: fixture.room.meta,
      frames: fixture.frames,
      events: fixture.events,
    })
  })

  app.delete('/api/room-cross-instance/leave', async (c) => {
    const roomId = c.req.query('roomId')
    const fixture = roomId ? crossInstanceRooms.get(roomId) : undefined
    if (!roomId || !fixture) return c.json({ ok: true, instance: INST })
    crossInstanceRooms.delete(roomId)
    fixture.stopPresence?.()
    fixture.unsubscribe()
    await Promise.all([fixture.participant, ...fixture.others].map((participant) => participant.leave()))
    return c.json({ ok: true, instance: INST })
  })

  app.post('/api/broadcast-cross-instance/subscribe', async (c) => {
    const key = c.req.query('key')
    if (!key) return c.json({ ok: false, reason: 'missing key' }, 400)
    if (crossInstanceBroadcasts.has(key)) return c.json({ ok: true, instance: INST })

    const channel = new BroadcastChannel<unknown>({ key })
    const received: unknown[] = []
    const ordering: CrossInstanceBroadcastFixture['ordering'] = []
    const readiness = crypto.randomUUID()
    const unsubscribeText = channel.subscribe((data, { seq, timestamp }) => {
      if (data === readiness) return
      received.push(data)
      ordering.push({ seq, timestamp })
    })
    const unsubscribeBinary = channel.subscribeBinary((data, { seq, timestamp }) => {
      received.push(`binary:${data[0]}`)
      ordering.push({ seq, timestamp })
    })
    const unsubscribe = () => {
      unsubscribeText()
      unsubscribeBinary()
    }
    // A publish right after a subscribe waits until the subscription is set up, so other instances' publishes reach it.
    await channel.publish(readiness)
    crossInstanceBroadcasts.set(key, { channel, received, ordering, unsubscribe })
    return c.json({ ok: true, instance: INST })
  })

  app.post('/api/broadcast-cross-instance/publish', async (c) => {
    const key = c.req.query('key')
    if (!key) return c.json({ ok: false, reason: 'missing key' }, 400)
    const body = await c.req.json()
    // `kind=binary`: a one-byte frame, the body's number.
    const receipt =
      c.req.query('kind') === 'binary'
        ? await Broadcast.publishBinary(key, new Uint8Array([numberOf(body)]))
        : await Broadcast.publish(key, body)
    return c.json({ ok: true, instance: INST, seq: receipt.seq, timestamp: receipt.timestamp })
  })

  app.get('/api/broadcast-cross-instance/received', (c) => {
    const key = c.req.query('key')
    const fixture = key ? crossInstanceBroadcasts.get(key) : undefined
    if (!fixture) return c.json({ ok: false, reason: 'broadcast fixture not subscribed on this instance' }, 404)
    return c.json({ ok: true, instance: INST, received: fixture.received, ordering: fixture.ordering })
  })

  app.delete('/api/broadcast-cross-instance/unsubscribe', async (c) => {
    const key = c.req.query('key')
    const fixture = key ? crossInstanceBroadcasts.get(key) : undefined
    if (!key || !fixture) return c.json({ ok: true, instance: INST })
    crossInstanceBroadcasts.delete(key)
    fixture.unsubscribe()
    await fixture.channel.close()
    return c.json({ ok: true, instance: INST })
  })

  // Test-only: the in-memory backend fails a store call, or drops a message, when a test asks (failing-backend.ts).
  app.post('/api/backend/fault', async (c) => {
    addBackendFault(await c.req.json())
    return c.json({ ok: true })
  })
}

async function allKeys(client: Redis): Promise<string[]> {
  const keys = new Set<string>()
  for await (const batch of client.scanStream({ count: 1000 })) for (const key of textListOf(batch)) keys.add(key)
  return [...keys]
}

/** Redis Cluster runs a transaction on keys of one slot only, such as those with one hash tag. */
function byHashTag(keys: string[]): string[][] {
  return Object.values(Object.groupBy(keys, (key) => /\{(.+?)\}/.exec(key)?.[1] ?? key)).map((group) => group ?? [])
}

async function runTransaction(transaction: ChainableCommander): Promise<unknown[]> {
  const replies = present(await transaction.exec(), "a transaction's replies")
  return replies.map(([error, reply]) => {
    if (error) throw error
    return reply
  })
}
