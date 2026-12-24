export { hasNodeSqlite, sqliteStorage }

import type { SQLInputValue, SQLOutputValue } from 'node:sqlite'
import type { DurableStorage, SqlBinding, SqlCursor, SqlRow, SqlValue } from '../adapter/cloudflare/sqlStorage.js'

// node:sqlite came in Node 22.5, and the lowest Node that `engines` allows is 22.0: its specs run where it is.
const nodeSqlite: typeof import('node:sqlite') | null = await import('node:sqlite').catch(() => null)
const hasNodeSqlite = nodeSqlite !== null

/** A Durable Object's SQLite storage over node:sqlite, as far as Telefunc uses it: a blob is bound and read as
 *  Cloudflare's storage does, as an ArrayBuffer. */
function sqliteStorage(): DurableStorage & { getAlarm(): Promise<number | null> } {
  if (!nodeSqlite) throw new Error(`node:sqlite needs Node 22.5 or later, and this is Node ${process.versions.node}`)
  const db = new nodeSqlite.DatabaseSync(':memory:')
  const sql = {
    exec(query: string, ...values: SqlBinding[]): SqlCursor {
      const bindings = values.map(binding)
      if (/^\s*SELECT/i.test(query)) {
        return cursor(
          db
            .prepare(query)
            .all(...bindings)
            .map(row),
          0,
        )
      }
      if (/\bRETURNING\b/i.test(query)) {
        const rows = db
          .prepare(query)
          .all(...bindings)
          .map(row)
        return cursor(rows, rows.length)
      }
      if (bindings.length === 0 && !/^\s*(INSERT|UPDATE|DELETE)/i.test(query)) {
        db.exec(query)
        return cursor([], 0)
      }
      return cursor([], Number(db.prepare(query).run(...bindings).changes))
    },
  }
  let alarm: number | null = null
  return {
    sql,
    getAlarm: async () => alarm,
    setAlarm: async (at: number) => void (alarm = at),
    deleteAlarm: async () => void (alarm = null),
    transactionSync<T>(fn: () => T): T {
      db.exec('BEGIN')
      try {
        const result = fn()
        db.exec('COMMIT')
        return result
      } catch (error) {
        db.exec('ROLLBACK')
        throw error
      }
    },
  }
}

/** As Cloudflare's cursor: `one()` throws unless there is exactly one row; `rowsWritten` counts the rows changed. */
function cursor(rows: SqlRow[], rowsWritten: number): SqlCursor {
  return {
    toArray: () => rows,
    one: () => {
      const [only] = rows
      if (only === undefined || rows.length !== 1) {
        throw new Error(`Expected exactly one row from the query, got ${rows.length}`)
      }
      return only
    },
    rowsWritten,
  }
}

function binding(value: SqlBinding): SQLInputValue {
  if (value instanceof ArrayBuffer) return blob(new Uint8Array(value))
  if (value instanceof Uint8Array) return blob(value)
  return value
}

/** `bytes` as node:sqlite binds them as a blob: Node 22's binds an empty view of an empty ArrayBuffer as NULL. */
function blob(bytes: Uint8Array): Uint8Array {
  if (bytes.byteLength === 0) return new Uint8Array(0)
  return bytes
}

/** A node:sqlite row as Cloudflare's storage gives it: a blob as an ArrayBuffer of its own. */
function row(read: Record<string, SQLOutputValue>): SqlRow {
  const values: SqlRow = {}
  for (const [column, value] of Object.entries(read)) values[column] = sqlValue(column, value)
  return values
}

function sqlValue(column: string, value: SQLOutputValue): SqlValue {
  if (value instanceof Uint8Array) return new Uint8Array(value).buffer
  if (typeof value === 'bigint')
    throw new Error(`The column '${column}' read a bigint, which Cloudflare's storage never does`)
  return value
}
