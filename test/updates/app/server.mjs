import { createServer } from 'node:http'
import { existsSync, readFileSync, renameSync, writeFileSync } from 'node:fs'
import { parentPort, workerData } from 'node:worker_threads'
import { Telefunc } from 'telefunc/node'
import { Broadcast } from 'telefunc'
import { installPostgres } from '@telefunc/postgres'
import { installRedis } from '@telefunc/redis'
import { Room } from '@telefunc/room'
import { Doc } from '@telefunc/yjs'
import '@telefunc/room/server'
import '@telefunc/yjs/server'
import '@telefunc/live'
import { liveDrizzle } from '@telefunc/live/drizzle/postgres'
import { drizzle } from 'drizzle-orm/node-postgres'
import { eq } from 'drizzle-orm'
import { pgTable, text } from 'drizzle-orm/pg-core'
import { Redis } from 'ioredis'
import pg from 'pg'

const { backend, version } = workerData
const database = { user: 'postgres', password: 'test' }
if (backend === 'redis') installRedis(new Redis({ host: process.env.REDIS_HOST }))
else installPostgres(new pg.Pool(database))

const pool = new pg.Pool(database)
await pool.query('create table if not exists todos (title text primary key)')
const db = liveDrizzle(drizzle({ client: pool }))
const todos = pgTable('todos', { title: text().primaryKey() })

const news = Promise.withResolvers()
const subscription = Broadcast.subscribeBinary('news', news.resolve)
await subscription.opened

let host
const hosting = Promise.withResolvers()
function run(_room, participant) {
  host = participant
  hosting.resolve()
  return () => {
    host = undefined
  }
}

const telefunctions = {
  async onOpen() {
    const room = await Room.getOrCreate('lobby', { meta: { title: version }, emptyTimeout: Infinity, tail: true })
    await Room.host(room, run)
    Room.allow(room, { join: true, publish: true, meta: true, send: true })
    const doc = await Doc.open({
      room,
      name: 'draft',
      load() {
        if (existsSync(backend)) return readFileSync(backend)
        return null
      },
      save(bytes) {
        const file = backend + '.' + version
        writeFileSync(file, bytes)
        renameSync(file, backend)
      },
    })
    Doc.allow(doc, { edit: true })
    return { room, doc }
  },
  async onHosting() {
    return Boolean(host)
  },
  async onHandOver() {
    await host.leave()
  },
  async onTakeOver() {
    await hosting.promise
    await Room.updateMeta('lobby', { title: version })
  },
  async onSave() {
    await Doc.close({ room: 'lobby', name: 'draft' })
  },
  async onPublish() {
    await Broadcast.publishBinary('news', Uint8Array.of(42))
  },
  async onNews() {
    return Array.from(await news.promise)
  },
  async onTodos() {
    return await db.select().from(todos).where(eq(todos.title, backend)).live()
  },
  async onAdd() {
    await db.insert(todos).values({ title: backend })
  },
  async *onStream() {
    yield 'hello'
    yield version
  },
}

const app = new Telefunc({ telefunctions })
const server = createServer(async (req, res) => {
  if (await app.serve({ req, res })) return
  res.writeHead(404).end()
})
app.installWebSocket(server)
server.listen(0, '127.0.0.1', () => parentPort.postMessage(`http://127.0.0.1:${server.address().port}/_telefunc`))
