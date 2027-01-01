import { setTimeout as sleep } from 'node:timers/promises'
import { Redis } from 'ioredis'
import { afterAll, describe, expect, it } from 'vitest'
import { BackendError, Broadcast } from 'telefunc'
import { Room } from '@telefunc/room'
import { getRoomPlane } from '@telefunc/room/backend'
import { installRedis } from '../index.js'
import { docker, forwarder, hostOf, runs, STORES, startStore, type Store } from '../../test/stores.js'

/** Keys of the data set the store loads, and the wait per key while loading it: about 6 s of LOADING. */
const LOADED_KEYS = 200_000
const LOAD_DELAY_US = 30

/** A client of the store at `host` that sends its commands while the store loads, as ioredis's ready check would wait
 *  out the load. */
function clientOf(host: string): Redis {
  const redis = new Redis({ host, enableReadyCheck: false, retryStrategy: () => 50, maxRetriesPerRequest: null })
  redis.on('error', () => {})
  return redis
}

async function loading(admin: Redis): Promise<boolean> {
  return /^loading:1\r?$/m.test(await admin.info('persistence'))
}

/** The store, restarted with a data set it loads slowly; its admin client once the store answers LOADING. */
async function loadingStore(store: Store): Promise<{ host: string; admin: Redis }> {
  const { name, admin: started } = await startStore(
    store,
    ...['--enable-debug-command', 'yes', '--key-load-delay', String(LOAD_DELAY_US)],
    // It answers clients while it loads only between such chunks of its data set, by default 2 MB.
    ...['--loading-process-events-interval-bytes', '1024'],
  )
  started.disconnect()
  const host = () => hostOf(name)
  const filler = clientOf(host())
  await filler.call('DEBUG', 'POPULATE', String(LOADED_KEYS), 'loaded')
  await filler.call('SAVE')
  filler.disconnect()
  docker('restart', '--time', '0', name)
  const admin = clientOf(host())
  for (let tries = 0; !(await loading(admin).catch(() => false)); tries++) {
    if (tries > 200) throw new Error(`${store.name} never answered LOADING`)
    await sleep(10)
  }
  return { host: host(), admin }
}

describe.runIf(runs)('a write made while the store loads its data set', () => {
  let proxy: Awaited<ReturnType<typeof forwarder>> | undefined
  let app: Redis | undefined
  afterAll(() => {
    app?.disconnect()
    proxy?.close()
  })

  for (const store of STORES) {
    it(`${store.name}: a room and a reliable broadcast wait for the load to finish`, async () => {
      if (proxy === undefined) {
        proxy = await forwarder()
        app = new Redis({ port: proxy.port, enableReadyCheck: false, retryStrategy: () => 50, lazyConnect: true })
        app.on('error', () => {})
        installRedis(app)
      }
      const { host, admin } = await loadingStore(store)
      proxy.to(host)
      // A read answered LOADING: the backend's command client reached this store, so the writes below are its own.
      for (let tries = 0; ; tries++) {
        const read = await getRoomPlane()
          .direct.reads.readHead('r-none')
          .catch((error: unknown) => error)
        if (read instanceof BackendError && read.code === 'unavailable') break
        if (tries > 200) throw new Error(`the backend never reached ${store.name} while it loads`)
        await sleep(10)
      }
      const id = `r-${store.image}`
      const [created, sent] = await Promise.all([Room.create(id), Broadcast.publish('k', 'while loading')])
      expect(sent.key).toBe('k')
      expect(await loading(admin)).toBe(false)
      expect(created.id).toBe(id)
      expect((await Room.get(id))?.id).toBe(id)
      admin.disconnect()
    }, 120_000)
  }
})
