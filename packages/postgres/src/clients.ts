export { clients }
export type { AppClient, Clients, Session }

import { raceTimeout } from 'telefunc/__internal'
import { failure } from './Connection.js'
import { assertUsage } from './assert.js'
import type pg from 'pg'
import type postgres from 'postgres'

// The public type also accepts a postgres.js 3 client when built with 4's types.
type Sql = { unsafe: (...args: never[]) => unknown; options: object }
type Pool = { totalCount: number; connect: (...args: never[]) => unknown; options: object }
type AppClient = Pool | Sql
type Hooks = { notify(channel: string, payload: string): void; closed(): void }
type Args = (string | null)[]
class Session {
  closed = false
  private opening?: Promise<void>

  constructor(
    private readonly send: <T>(statement: string, args: Args) => Promise<T | undefined>,
    private readonly end: () => Promise<void>,
    private readonly pool?: pg.Pool,
  ) {}

  async execute<T>(statement: string, args: Args = [], deadline = Infinity): Promise<T | undefined> {
    // With no open sockets pg would try to connect once for every queued query.
    if (this.pool && !this.pool.totalCount) this.opening ??= this.connect(this.pool)
    if (this.opening) await this.opening
    const ms = Math.min(15_000, deadline - performance.now())
    return raceTimeout(this.send<T>(statement, args), Math.max(1, Math.ceil(ms)), () => {
      void this.close()
      throw new Error('Postgres did not answer.')
    })
  }

  async query<T>(statement: string, args?: Args, deadline?: number): Promise<T> {
    const value = await this.execute<T>(statement, args, deadline)
    if (value === undefined) throw new Error('Postgres returned no value.')
    return value
  }

  private async connect(pool: pg.Pool): Promise<void> {
    try {
      const client = await pool.connect()
      client.release()
    } catch (error) {
      throw failure(error)
    } finally {
      this.opening = undefined
    }
  }

  async close() {
    if (this.closed) return
    this.closed = true
    await this.end()
  }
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
      let pool: pg.Pool | undefined
      if (hooks) {
        const client = new Client(settings)
        client.on('notification', ({ channel, payload }) => hooks.notify(channel, payload ?? ''))
        client.on('error', hooks.closed)
        client.on('end', hooks.closed)
        await client.connect()
        session = client
      } else {
        const { default: pg } = await import('pg')
        pool = new pg.Pool(settings)
        session = pool
        session.on('error', () => {})
      }
      return new Session(
        async <T>(statement: string, args: Args) => {
          const result = await session.query<{ value: T }>(statement, args)
          return result.rows?.[0]?.value
        },
        () => session.end(),
        pool,
      )
    },
  }
}

function postgresJs(options: object): Clients {
  const { host, port, database, user, pass, ssl, path, target_session_attrs } = options as postgres.ParsedOptions
  return {
    key: JSON.stringify(['postgres', host, port, user, database]),
    async open(hooks) {
      const { default: postgres } = await import('postgres')
      let max = POOL_SIZE
      let idle = 10
      if (!('unref_sockets' in options)) idle = 0.01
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
        target_session_attrs,
        connection: { options: sessionOptions, application_name: 'telefunc', statement_timeout: 12_000 },
        max,
        idle_timeout: idle,
        unref_sockets: !hooks,
        connect_timeout: 5,
        max_lifetime: 0,
        fetch_types: false,
        onnotify: hooks?.notify,
        onclose: hooks?.closed,
        onnotice: () => {},
      })
      return new Session(
        async <T>(statement: string, args: Args) => {
          const rows = await sql.unsafe<{ value: T }[]>(statement, args)
          return rows[0]?.value
        },
        () => sql.end({ timeout: 0 }),
      )
    },
  }
}
