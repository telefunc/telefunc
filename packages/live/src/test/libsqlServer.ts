import { mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { DatabaseSync, type SQLInputValue, type SQLOutputValue } from 'node:sqlite'
import { assert } from '../util/assert.js'

// The part of Hrana, libSQL's protocol, that `@libsql/client` speaks over HTTP:
// https://github.com/tursodatabase/libsql/blob/main/docs/HTTP_V2_SPEC.md
type Value = { type: 'null' } | { type: 'integer' | 'text'; value: string } | { type: 'float'; value: number }
type Stmt = { sql?: string; sql_id?: number; args?: Value[] }
type Condition =
  | { type: 'ok' | 'error'; step: number }
  | { type: 'not'; cond: Condition }
  | { type: 'and' | 'or'; conds: Condition[] }
type StreamRequest =
  | { type: 'execute'; stmt: Stmt }
  | { type: 'batch'; batch: { steps: { condition?: Condition; stmt: Stmt }[] } }
  | { type: 'store_sql'; sql_id: number; sql: string }
  | { type: 'close' | 'close_sql' }

/** One client's connection, which its requests name by the last answer's baton. */
type Stream = { db: DatabaseSync; texts: Map<number, string> }

/** A libSQL server holding what `setup` creates, as a `createClient()` config: `requests()` tells how many it got since
 *  the last call, and `loseAnswers()` keeps its answers from the client from now on. */
export function libsqlServer(setup: string) {
  const folder = mkdtempSync(join(tmpdir(), 'live-libsql-server-'))
  const connect = (): Stream => ({ db: new DatabaseSync(join(folder, 'db')), texts: new Map() })
  const streams = new Map<string, Stream>()
  const first = connect()
  first.db.exec(`pragma journal_mode = wal; ${setup}`)
  let count = 0
  let isLosing = false

  const answer = async (request: Request): Promise<Response> => {
    count++
    const { baton, requests } = (await request.json()) as { baton: string | null; requests: StreamRequest[] }
    const stream = (baton !== null && streams.get(baton)) || connect()
    if (baton !== null) streams.delete(baton)
    const results = requests.map((each) => {
      const { result, error } = attempt(() => run(each, stream))
      return error ? { type: 'error', error } : { type: 'ok', response: { type: each.type, result } }
    })
    if (requests.some(({ type }) => type === 'close')) {
      stream.db.close()
      if (isLosing) throw new TypeError('fetch failed')
      return Response.json({ baton: null, base_url: null, results })
    }
    const next = crypto.randomUUID()
    streams.set(next, stream)
    if (isLosing) throw new TypeError('fetch failed')
    return Response.json({ baton: next, base_url: null, results })
  }
  return {
    config: { url: 'http://libsql.test', fetch: answer as (request: unknown) => Promise<Response> },
    requests() {
      const got = count
      count = 0
      return got
    },
    loseAnswers() {
      isLosing = true
    },
    stop() {
      for (const { db } of [first, ...streams.values()]) db.close()
      rmSync(folder, { recursive: true, force: true })
    },
  }
}

function run(request: StreamRequest, stream: Stream): unknown {
  if (request.type === 'execute') return execute(request.stmt, stream)
  if (request.type === 'store_sql') stream.texts.set(request.sql_id, request.sql)
  if (request.type !== 'batch') return undefined
  const steps: Attempt[] = []
  for (const { condition, stmt } of request.batch.steps) {
    const runs = !condition || holds(condition, steps)
    steps.push(runs ? attempt(() => execute(stmt, stream)) : {})
  }
  return {
    step_results: steps.map(({ result }) => result ?? null),
    step_errors: steps.map(({ error }) => error ?? null),
  }
}

function holds(condition: Condition, steps: Attempt[]): boolean {
  switch (condition.type) {
    case 'ok':
      return steps[condition.step]?.result !== undefined
    case 'error':
      return steps[condition.step]?.error !== undefined
    case 'not':
      return !holds(condition.cond, steps)
    case 'and':
      return condition.conds.every((each) => holds(each, steps))
    case 'or':
      return condition.conds.some((each) => holds(each, steps))
  }
}

function execute({ sql, sql_id = -1, args = [] }: Stmt, { db, texts }: Stream) {
  const text = sql ?? texts.get(sql_id)
  assert(text !== undefined)
  const before = counts(db)
  const statement = db.prepare(text)
  statement.setReadBigInts(true)
  statement.setReturnArrays(true)
  const rows = statement.all(...args.map(valueOf)) as unknown as SQLOutputValue[][]
  const after = counts(db)
  return {
    cols: statement.columns().map(({ name, type }) => ({ name, decltype: type })),
    rows: rows.map((row) => row.map(sent)),
    affected_row_count: after.total === before.total ? 0 : after.changed,
    last_insert_rowid: /^\s*(insert|replace)\b/i.test(text) ? String(after.rowid) : null,
  }
}

function counts(db: DatabaseSync) {
  const counts = db.prepare('select total_changes() as total, changes() as changed, last_insert_rowid() as rowid').get()
  assert(counts)
  return counts
}

function valueOf(value: Value): SQLInputValue {
  if (value.type === 'null') return null
  if (value.type === 'integer') return BigInt(value.value)
  return value.value
}

function sent(value: SQLOutputValue): Value {
  if (value === null) return { type: 'null' }
  if (typeof value === 'bigint') return { type: 'integer', value: String(value) }
  if (typeof value === 'number') return { type: 'float', value }
  assert(typeof value === 'string')
  return { type: 'text', value }
}

type Attempt = { result?: unknown; error?: { message: string; code: string } }

function attempt(run: () => unknown): Attempt {
  try {
    return { result: run() }
  } catch (err) {
    return { error: { message: `SQLite error: ${(err as Error).message}`, code: 'SQLITE_CONSTRAINT' } }
  }
}
