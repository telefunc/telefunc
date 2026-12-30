export { atAnotherServer, rows, databases }

import { execFile } from 'node:child_process'
import { promisify } from 'node:util'
import { afterAll, vi } from 'vitest'
import { Room } from '@telefunc/room'
import { forwarder, type Forwarder } from '../../redis/test/forwarder.js'
import { installPostgres } from '../src/index.js'
import { app } from './app.js'
import { backend, pool, stores } from './stores.js'

const databases = stores.map(({ host, version }) => ({ host, name: 'Postgres ' + version }))
let destination: string | undefined
let proxy: Forwarder | undefined
afterAll(() => proxy?.close())

async function rows({ host }: { host: string }) {
  const database = pool(host)
  await backend(database).connection.listen()
  await database.query('create table if not exists documents(key text primary key, bytes bytea); truncate documents')
  if (!proxy) {
    proxy = await forwarder()
    installPostgres(pool('127.0.0.1', proxy.port))
  }
  const route = proxy
  function to(host: string) {
    if (host === destination) return
    destination = host
    route.to(host, 5432)
  }
  to(host)
  await vi.waitFor(() => Room.get('missing'), 5000)
  return { admin: app(database), host, to }
}

async function atAnotherServer(host: string, id: string, work: string): Promise<string[]> {
  const server = `
import pg from 'pg'
import { Room } from '@telefunc/room'
import { installPostgres } from '@telefunc/postgres'
import { app as documents } from './test/app.ts'
const pool = new pg.Pool({host: process.argv[1], user: 'postgres', password: 'test'})
installPostgres(pool)
const app = documents(pool)
const id = process.argv[2]
${work}
process.exit(0)`
  const { stdout } = await promisify(execFile)(process.execPath, ['--input-type=module', '-e', server, host, id], {
    cwd: new URL('..', import.meta.url),
    timeout: 60_000,
  })
  return stdout.trim().split('\n')
}
