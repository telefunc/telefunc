import assert from 'node:assert'
import { DatabaseSync, type StatementSync } from 'node:sqlite'

/** A stand-in for a Worker's D1 binding (`env.DB`), on a node:sqlite database in memory: the parts `@telefunc/live`
 *  calls. Like D1, it takes at most 100 values. */
export function d1Database(schema = "create table t (id integer primary key, x text); insert into t values (1, 'a')") {
  const db = new DatabaseSync(':memory:')
  db.exec(schema)
  const statements = new WeakMap<object, (arrays: boolean) => { names: string[]; rows: object[] }>()
  const statementOf = (text: string, values: unknown[]) => {
    if (values.length > 100) throw new Error('D1_ERROR: too many SQL variables')
    const rowsOf = (arrays: boolean) => {
      const prepared: StatementSync = refusing(() => db.prepare(text))
      prepared.setReturnArrays(arrays)
      return { names: prepared.columns().map((c) => c.name), rows: refusing(() => prepared.all(...(values as []))) }
    }
    const statement = {
      bind: (...bound: unknown[]) => statementOf(text, bound),
      all: async () => ({ results: rowsOf(false).rows }),
      run: async () => ({ results: rowsOf(false).rows }),
      first: async () => rowsOf(false).rows[0] ?? null,
      raw: async (options?: { columnNames?: boolean }) => {
        const { names, rows } = rowsOf(true)
        const arrays = rows.map((row) => Object.values(row))
        return options?.columnNames ? [names, ...arrays] : arrays
      },
    }
    statements.set(statement, rowsOf)
    return statement
  }
  return {
    prepare: (text: string) => statementOf(text, []),
    batch: async (batched: object[]) => {
      db.exec('BEGIN')
      try {
        const results = batched.map((statement) => {
          const rowsOf = statements.get(statement)
          assert(rowsOf)
          return { results: rowsOf(false).rows }
        })
        db.exec('COMMIT')
        return results
      } catch (err) {
        db.exec('ROLLBACK')
        throw err
      }
    },
    exec: async (text: string) => refusing(() => db.exec(text)),
  }
}

/** Runs `call`, whose error comes as D1 words SQLite's. */
function refusing<T>(call: () => T): T {
  try {
    return call()
  } catch (err) {
    throw new Error(`D1_ERROR: ${(err as Error).message}: SQLITE_ERROR`)
  }
}
