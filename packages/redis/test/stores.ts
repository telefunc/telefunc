// The stores the store specs (`pnpm run test:redis-stores`) run against, each in Docker, and what they share.
export {
  STORES,
  STORE_START_MS,
  runs,
  docker,
  startStore,
  startServer,
  hostOf,
  removeStores,
  forwarder,
  type Forwarder,
  reached,
  endReached,
  snapshot,
  changedKeys,
  until,
  holdUnsubscribes,
  oversizeJoin,
  type Store,
}

import { setTimeout as sleep } from 'node:timers/promises'
import { isDeepStrictEqual } from 'node:util'
import { Redis } from 'ioredis'
import { inject, vi } from 'vitest'
import { BackendError } from 'telefunc'
import { raceTimeout } from 'telefunc/__internal'
import { Room } from '@telefunc/room'
import { installRedis } from '../src/index.js'
import { RedisConnection } from '../src/connection/RedisConnection.js'
import { docker, RUN_LABEL, removeInBackground, runs, STORES, type Store } from './docker.js'
import { forwarder, pointNowhere, type Forwarder } from './forwarder.js'

/** The stores this process started and hasn't removed, each with the admin client `startStore()` made of it. */
const containers: { name: string; admin: Redis }[] = []

/** How many stores this process started: each container's name is its own, as one being removed may still hold an
 *  earlier one's. */
let started = 0

/** The store in a container of its own, once it answers; the container's name, its address, and an admin client of it. */
function startStore(store: Store, ...options: string[]): Promise<{ name: string; host: string; admin: Redis }> {
  return startServer(store, {
    port: 6379,
    command: [store.server, '--protected-mode', 'no', '--save', '', '--appendonly', 'no', ...options],
  })
}

/** A server of the store's image in a container of its own, once it answers on `port`: `command` runs it, through
 *  `entrypoint` if given. The container's name, its address, and an admin client of the server. */
async function startServer(
  store: Store,
  { port, command, entrypoint }: { port: number; command: string[]; entrypoint?: string },
): Promise<{ name: string; host: string; admin: Redis }> {
  const name = `tf-redis-stores-${process.pid}-${started++}`
  let entry: string[] = []
  if (entrypoint !== undefined) entry = ['--entrypoint', entrypoint]
  docker(
    'run',
    '--detach',
    '--name',
    name,
    '--label',
    `${RUN_LABEL}=${storeSpecsRun()}`,
    ...entry,
    store.image,
    ...command,
  )
  const host = hostOf(name)
  const admin = new Redis({ host, port, retryStrategy: () => 50, maxRetriesPerRequest: null })
  admin.on('error', () => {})
  containers.push({ name, admin })
  for (let tries = 0; (await admin.ping().catch(() => null)) !== 'PONG'; tries++) {
    if (tries > 200) throw new Error(`${store.name} never answered`)
    await sleep(25)
  }
  return { name, host, admin }
}

/** The address of the store's container, which a restart can change. */
function hostOf(name: string): string {
  return docker('inspect', '--format', '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}', name)
}

/** The run's id, which its global setup provides. */
function storeSpecsRun(): string {
  const run = inject('storeSpecsRun')
  if (typeof run !== 'string')
    throw new Error(
      'The store specs run with packages/redis/vitest.stores.config.ts, whose global setup removes their containers.',
    )
  return run
}

/** Removes the stores this process started so far, as a row does before it starts its own. First their admin clients
 *  end and every forwarder points nowhere, as Docker gives a removed container's address to the next container it
 *  starts, another spec file's too: a client that reconnected to it would reach that store. The containers' removal
 *  then runs beside the row, which doesn't wait for Docker: those still there at the run's end go with its global
 *  teardown, as do those a spec file leaves at its end. */
function removeStores(): void {
  pointNowhere()
  const removed = containers.splice(0)
  for (const { admin } of removed) admin.disconnect()
  removeInBackground(removed.map(({ name }) => name))
}

/** The app's client a spec file's backend is installed on, and the forwarder it reaches each row's store through: made
 *  by the file's first `reached()`. */
let reach: { proxy: Forwarder; app: Redis } | undefined

/** The budget of a store's start (`startStore()`, `reached()`) in a spec's `beforeAll`, which a loaded machine can stretch
 *  well past a row's 5 s. */
const STORE_START_MS = 60_000

/** A new store of the row's, which the backend reaches through the forwarder, logging in as `telefunc`. The last row's
 *  store goes first, so a file leaves only its last row's to the run's global teardown. */
async function reached(store: Store): Promise<Redis> {
  if (reach === undefined) {
    const proxy = await forwarder()
    const app = new Redis({ port: proxy.port, username: 'telefunc', password: 'pw', lazyConnect: true })
    app.on('error', () => {})
    installRedis(app)
    reach = { proxy, app }
  }
  removeStores()
  const { host, admin } = await startStore(store)
  await admin.call('ACL', 'SETUSER', 'telefunc', 'on', '>pw', '~*', '&*', '+@all')
  reach.proxy.to(host)
  // Pointing the forwarder at this store dropped the backend's connections to the last one: a read gets past the
  // store, to a room that isn't there, once they are back.
  const answers = () =>
    Room.get('r-none').then(
      () => true,
      (error: unknown) => !(error instanceof BackendError),
    )
  for (let tries = 0; !(await answers()); tries++) {
    if (tries > 200) throw new Error(`the backend never reached ${store.name}`)
    await sleep(25)
  }
  return admin
}

/** Ends the client and the forwarder `reached()` made: a spec file's `afterAll`. */
function endReached(): void {
  reach?.app.disconnect()
  reach?.proxy.close()
  reach = undefined
}

/** Every key under Telefunc's prefix and what it holds as the store's bytes, a hash's fields in their bytes' order. */
async function snapshot(admin: Redis): Promise<Map<string, unknown>> {
  const keys = (await admin.keys('tf:*')).sort()
  const held = async (key: string) => {
    if ((await admin.type(key)) === 'hash') return hashFields(admin, key)
    return admin.dumpBuffer(key)
  }
  return new Map(await Promise.all(keys.map(async (key) => [key, await held(key)] as const)))
}

/** The hash's fields and values as raw bytes, which text would decode alike where a byte isn't UTF-8 on its own. */
async function hashFields(admin: Redis, key: string): Promise<[field: Buffer, value: Buffer][]> {
  // `hgetallBuffer` decodes the fields, so HGETALL's reply is read as it came: field, value, field, value.
  const reply = await admin.callBuffer('HGETALL', key)
  if (!Array.isArray(reply)) throw new Error(`HGETALL ${key} answered ${String(reply)}`)
  const parts: unknown[] = reply
  const pairs: [Buffer, Buffer][] = []
  for (let i = 0; i < parts.length; i += 2) {
    const [field, value] = [parts[i], parts[i + 1]]
    if (!Buffer.isBuffer(field) || !Buffer.isBuffer(value))
      throw new Error(`HGETALL ${key} answered a part that isn't bytes`)
    pairs.push([field, value])
  }
  return pairs.sort(([a], [b]) => Buffer.compare(a, b))
}

/** The keys whose value differs between two snapshots, one taken before and one after. */
function changedKeys(before: Map<string, unknown>, after: Map<string, unknown>): string[] {
  const keys = new Set([...before.keys(), ...after.keys()])
  return [...keys].filter((key) => !isDeepStrictEqual(before.get(key), after.get(key))).sort()
}

/** Whether `check` held within `ms`, asked every 20 ms. */
async function until(check: () => Promise<boolean>, ms: number): Promise<boolean> {
  for (const end = Date.now() + ms; Date.now() < end; await sleep(20)) if (await check()) return true
  return check()
}

// A join whose meta is past the size the store commits: the backend's next UNSUBSCRIBE is held until the row saw
// the inbox the join opened still subscribed, then let go.

/** While set, the next UNSUBSCRIBE of the backend's subscriber tells its channels and waits for `release`. */
let unsubscribeHeld: { reached: PromiseWithResolvers<string[]>; release: PromiseWithResolvers<void> } | null = null

/** Every subscriber socket the backend opens, its first included, holds an UNSUBSCRIBE while a row asks. */
function holdUnsubscribes(): void {
  const open = RedisConnection.prototype.openSubscriberSocket
  vi.spyOn(RedisConnection.prototype, 'openSubscriberSocket').mockImplementation(async function (
    this: RedisConnection,
  ) {
    const socket = await open.call(this)
    const unsubscribe = socket.unsubscribe.bind(socket)
    socket.unsubscribe = async (...channels: string[]) => {
      const held = unsubscribeHeld
      if (held !== null) {
        unsubscribeHeld = null
        held.reached.resolve(channels)
        await held.release.promise
      }
      return unsubscribe(...channels)
    }
    return socket
  })
}

type OversizeJoinRow = {
  room: Room
  /** The store whose keys are the deployment's. */
  admin: Redis
  /** Each channel's subscribers on the deployment. */
  subscribers: (channels: readonly string[]) => Promise<number[]>
}

/** The join's answer, the keys it changed, the inboxes its UNSUBSCRIBE named, their subscribers while it was held, and
 *  whether they went once it was let go. */
async function oversizeJoin({ room, admin, subscribers }: OversizeJoinRow) {
  // A first member holds this server's lease on the room and its subscriptions, so what the join leaves is what
  // changes.
  await room.join({ meta: { name: 'first' } })
  await sleep(200)
  const before = await snapshot(admin)
  const held = { reached: Promise.withResolvers<string[]>(), release: Promise.withResolvers<void>() }
  unsubscribeHeld = held
  try {
    const refused = room.join({ meta: { big: 'g'.repeat(29 * 1024 * 1024) } }).then(
      () => 'resolved',
      (error: unknown) => told(error),
    )
    const unsubscribing = await raceTimeout(held.reached.promise, 30_000, () => [])
    const inbox = unsubscribing.filter((channel) => channel.includes(':inbox:'))
    let whileHeld: number[] = []
    if (inbox.length > 0) whileHeld = await subscribers(inbox)
    held.release.resolve()
    const gone =
      inbox.length > 0 && (await until(async () => (await subscribers(inbox)).every((count) => count === 0), 5_000))
    const answer = await refused
    const changed = changedKeys(before, await snapshot(admin))
    return { answer, changed, inboxes: inbox.length, whileHeld, gone }
  } finally {
    unsubscribeHeld = null
    held.release.resolve()
  }
}

function told(error: unknown) {
  if (!(error instanceof Error)) return { value: typeof error }
  if (!('outcome' in error)) return { name: error.name, outcome: 'none' }
  return { name: error.name, outcome: String(error.outcome) }
}
