export { stores, pool, backend, ready }

import pg from 'pg'
import { afterEach, inject } from 'vitest'
import type { DriverAttempt } from 'telefunc/__internal'
import type { AppClient } from '../src/AppClient.js'
import { clients } from '../src/clients.js'
import { Connection } from '../src/Connection.js'
import { PostgresBackend } from '../src/PostgresBackend.js'

const stores = inject('postgresStores')
const opened: (() => Promise<void>)[] = []
afterEach(async () => {
  for (const close of opened.splice(0).reverse()) await close()
})

function pool(host: string, port = 5432, user = 'postgres') {
  const pool = new pg.Pool({ host, port, user, database: 'postgres', password: 'test' })
  opened.push(() => pool.end())
  return pool
}

function backend(app: AppClient) {
  const connection = new Connection(clients(app))
  opened.push(() => connection.close())
  return new PostgresBackend(connection)
}

async function ready(attempt: DriverAttempt) {
  if (attempt.state() === 'ready') return
  await new Promise<void>((resolve, reject) => {
    const off = attempt.onStateChange((state, reason) => {
      if (state === 'ready') resolve()
      if (state === 'closed') reject(reason ?? new Error('Subscription closed'))
      off()
    })
  })
}
