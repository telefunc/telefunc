export { app }

import type pg from 'pg'

/** What the app stores itself, separate from Telefunc's tables. */
function app(pool: pg.Pool) {
  return {
    options: pool.options,
    pool,
    async getBuffer(key: string): Promise<Buffer | null> {
      const result = await pool.query('select bytes from documents where key = $1', [key])
      return result.rows[0]?.bytes ?? null
    },
    async set(key: string, bytes: Buffer | string) {
      await pool.query('insert into documents values ($1,$2) on conflict (key) do update set bytes = excluded.bytes', [
        key,
        bytes,
      ])
    },
    async exists(key: string) {
      const result = await pool.query('select from documents where key = $1', [key])
      return result.rowCount ?? 0
    },
    async del(key: string) {
      await pool.query('delete from documents where key = $1', [key])
    },
  }
}
