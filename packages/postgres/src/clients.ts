export { clients }
export type { AppClient, Clients, Session }

import { assertUsage } from './assert.js'
import type pg from 'pg'
import type postgres from 'postgres'

// The public type also accepts a postgres.js 3 client when built with 4's types.
type Sql = { unsafe: (...args: never[]) => unknown; options: object }
type Pool = { totalCount: number; connect: (...args: never[]) => unknown; options: object }
type AppClient = Pool | Sql
type Hooks = { notify(channel: string, payload: string): void; closed(): void }
type Session = {
  query<T>(statement: string, args?: (string | null)[]): Promise<T>
  close(): Promise<void>
}
type Clients = {
  key: string
  open(hooks?: Hooks): Promise<Session>
}

const POOL_SIZE = 4
// Each statement after an advisory lock must see the preceding writer's commit.
const sessionOptions =
  '-c default_transaction_isolation=read\\ committed -c search_path=pg_catalog,pg_temp -c standard_conforming_strings=on'

function clients(app: AppClient): Clients {
  const message = 'Pass a pg.Pool or the sql client returned by postgres() to installPostgres().'
  assertUsage(app && app.options, message)
  if ('unsafe' in app && typeof app.unsafe === 'function') return postgresJs(app.options)
  assertUsage('totalCount' in app && 'Client' in app && typeof app.connect === 'function', message)
  return nodePostgres(app)
}

function nodePostgres(app: Pool): Clients {
  const { Client, options } = app as pg.Pool & { Client: typeof pg.Client }
  // Resolve the URL first. pg hides the password from a spread.
  const { host, port, user, database, password, ssl } = new Client(options)
  const settings = {
    ...options,
    connectionString: undefined,
    onConnect: undefined,
    types: undefined,
    host,
    port,
    user,
    database,
    password,
    ssl,
    binary: false,
    options: sessionOptions,
    application_name: 'telefunc',
    connectionTimeoutMillis: 5_000,
    query_timeout: 15_000,
    statement_timeout: 12_000,
    max: POOL_SIZE,
    allowExitOnIdle: true,
  }
  return {
    key: JSON.stringify(['pg', host, port, user, database]),
    async open(hooks) {
      let session: pg.Client | pg.Pool
      if (hooks) {
        const client = new Client(settings)
        client.on('notification', ({ channel, payload }) => hooks.notify(channel, payload ?? ''))
        client.on('error', hooks.closed)
        client.on('end', hooks.closed)
        await client.connect()
        session = client
      } else {
        const { default: pg } = await import('pg')
        session = new pg.Pool(settings)
        session.on('error', () => {})
      }
      return {
        async query<T>(statement: string, args?: (string | null)[]) {
          const result = await session.query<{ value: T }>(statement, args)
          return result.rows?.[0]?.value as T
        },
        close: () => session.end(),
      }
    },
  }
}

function postgresJs(options: object): Clients {
  const { host, port, database, user, pass, ssl, path } = options as postgres.ParsedOptions
  return {
    key: JSON.stringify(['postgres', host, port, user, database]),
    async open(hooks) {
      const { default: postgres } = await import('postgres')
      let max = POOL_SIZE
      let idle = 10
      if (hooks) {
        max = 1
        idle = 0
      }
      const sql = postgres({
        host,
        port,
        database: database ?? undefined,
        user,
        pass,
        ssl,
        path: path || undefined,
        connection: { options: sessionOptions, application_name: 'telefunc', statement_timeout: 12_000 },
        max,
        idle_timeout: idle,
        connect_timeout: 5,
        max_lifetime: 0,
        fetch_types: false,
        onnotify: hooks?.notify,
        onclose: hooks?.closed,
        onnotice: () => {},
      })
      return {
        async query<T>(statement: string, args: (string | null)[] = []) {
          const rows = await sql.unsafe<{ value: T }[]>(statement, args)
          return rows[0]?.value as T
        },
        close: () => sql.end({ timeout: 0 }),
      }
    },
  }
}
