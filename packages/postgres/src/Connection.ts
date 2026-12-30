export { Connection, failure, transient }

import { BackendError, createDeferred, raceTimeout, unrefTimer } from 'telefunc/__internal'
import { usageError } from './assert.js'
import type { Clients, Session } from './clients.js'
import { schema } from './schema.js'

const DIRECT =
  'Postgres notifications did not arrive. Pass a direct database address to installPostgres(). ' +
  'Avoid transaction pooling, including Supabase port 6543 and Neon hosts with -pooler.'

function failure(error: unknown, writing = false): BackendError {
  if (error instanceof BackendError) return error
  let code = ''
  if (error instanceof Error && 'code' in error) code = String(error.code)
  if (code === 'TF001') {
    return usageError(
      'The telefunc schema has a different owner or format. Check the database and role passed to installPostgres().',
    )
  }
  if (code === '42501') {
    return usageError(
      'Telefunc needs its own schema. As the database owner, grant the app permission or create it for the app:\n' +
        'GRANT CREATE ON DATABASE your_database TO your_role;\nCREATE SCHEMA telefunc AUTHORIZATION your_role;',
    )
  }
  // Invalid authorization or database name.
  if (code.startsWith('28') || code === '3D000') return usageError('Check the Postgres database, user and password.')
  if (code === '0A000' || (code === '08P01' && !writing)) return usageError(DIRECT)
  const group = code.slice(0, 2)
  // Transaction rollback, insufficient resources, lock unavailable, cancellation or read-only transaction.
  if (['40', '53', '55'].includes(group) || code === '57014' || code === '25006') {
    return new BackendError({ code: 'unavailable', outcome: 'not-run', message: 'Postgres is busy or read-only.' })
  }
  // Connection failures and server shutdown can leave a write's outcome unknown.
  if (code.length === 5 && group !== '08' && group !== '57' && code !== 'EPIPE') {
    return new BackendError({ code: 'failed', outcome: 'not-run', message: `Postgres refused a statement (${code}).` })
  }
  let outcome: BackendError['outcome'] = 'not-run'
  if (writing && code !== 'ECONNREFUSED' && code !== 'ENOTFOUND') outcome = 'may-have-run'
  return new BackendError({ code: 'unreachable', outcome, message: "Telefunc can't reach Postgres." })
}

function transient(error: unknown): error is BackendError {
  return error instanceof BackendError && (error.code === 'unreachable' || error.code === 'unavailable')
}

class Connection {
  readonly server = crypto.randomUUID()
  private pool?: Promise<Session>
  private listener?: Session
  private opening?: Promise<Session>
  private alarm?: ReturnType<typeof setTimeout>
  private due = Infinity
  private idle?: ReturnType<typeof setTimeout>
  private heartbeat?: ReturnType<typeof setInterval>
  private installed = false
  notify = (_channel: string, _lane: string) => {}
  disconnected = () => {}

  constructor(private readonly clients: Clients) {}

  async query<T>(statement: string, args: (string | null)[] = [], writing = false): Promise<T> {
    if (!this.installed) await this.open()
    const pool = await this.commands()
    try {
      return await pool.query<T>(statement, args)
    } catch (error) {
      throw failure(error, writing)
    }
  }

  async execute(statement: string, args: (string | null)[]): Promise<void> {
    if (!this.installed) await this.open()
    const pool = await this.commands()
    try {
      await pool.execute(statement, args)
    } catch (error) {
      throw failure(error, true)
    }
  }

  private async commands(): Promise<Session> {
    const current = this.pool
    if (current && (await current).closed && this.pool === current) this.pool = undefined
    return (this.pool ??= this.clients.open())
  }

  async listen(): Promise<Session> {
    const session = await this.open()
    clearTimeout(this.idle)
    return session
  }

  private async open(): Promise<Session> {
    if (this.listener) return this.listener
    this.opening ??= this.connect()
    try {
      return await this.opening
    } catch (error) {
      throw failure(error)
    } finally {
      this.opening = undefined
    }
  }

  private async connect(): Promise<Session> {
    const pool = await this.commands()
    if (!this.installed) {
      await pool.execute(schema)
      // A retry can distinguish a lost first request from a database crash that erased its answer.
      await pool.execute(
        'insert into telefunc.senders values ($1, 0, null, telefunc.milliseconds() + 60000) on conflict do nothing',
        [this.server],
      )
    }
    const probe = 'tf_' + crypto.randomUUID().replaceAll('-', '')
    const heard = createDeferred()
    let ended = false
    let session: Session | undefined
    session = await this.clients.open({
      notify: (channel, lane) => {
        if (channel === probe) heard.resolve()
        else if (session && this.listener === session) this.notify(channel, lane)
      },
      closed: () => {
        ended = true
        if (session && this.listener === session) this.disconnect()
      },
    })
    try {
      await this.probe(session, pool, probe, heard.promise)
      if (ended) throw failure(null)
      this.listener = session
      this.installed = true
      this.collectLater()
      this.heartbeat = unrefTimer(setInterval(() => void this.checkListener(session), 30_000))
      this.idle = unrefTimer(setTimeout(() => this.disconnect(), 0))
      return session
    } catch (error) {
      await session.close()
      throw error
    }
  }

  private async probe(session: Session, pool: Session, probe: string, heard: Promise<void>): Promise<void> {
    await session.execute(`listen ${probe}`)
    const pid = await session.query<number>('select pg_backend_pid() as value')
    const other = await pool.query<number>('select pg_backend_pid() as value, pg_notify($1, $2)', [probe, ''])
    if (pid === other) throw usageError(DIRECT)
    await raceTimeout(heard, 2000, () => {
      throw usageError(DIRECT)
    })
    await session.execute(`unlisten ${probe}`)
  }

  // A quiet connection can stop carrying notifications without a socket error.
  private async checkListener(session: Session): Promise<void> {
    try {
      await session.execute('select 1')
    } catch {
      if (this.listener === session) this.disconnect()
    }
  }

  disconnect(): void {
    clearInterval(this.heartbeat)
    clearTimeout(this.idle)
    const session = this.listener
    this.listener = undefined
    if (!session) return
    this.disconnected()
    void session.close()
  }

  collectLater(delay = 10_000): void {
    delay = Math.min(delay, 2147483647)
    const due = Date.now() + delay
    if (this.due <= due) return
    this.due = due
    clearTimeout(this.alarm)
    this.alarm = unrefTimer(setTimeout(() => void this.collect(), delay))
  }

  private async collect(): Promise<void> {
    this.due = Infinity
    try {
      const delay = await this.query<number | null>('select telefunc.collect(4096, true)::float8 as value')
      if (delay !== null) this.collectLater(Math.max(100, delay))
    } catch {
      this.collectLater()
    }
  }

  async close(): Promise<void> {
    this.disconnected = () => {}
    clearTimeout(this.alarm)
    this.disconnect()
    await (await this.pool)?.close()
  }
}
