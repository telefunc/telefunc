export { SequenceBlocks }

import type { OrderingInfo } from '../../backend/driverOrdering.js'
import { integerColumn, type SqlStore } from './sqlStorage.js'

const BLOCK_SIZE = 65_536
type Block = { mark: OrderingInfo; end: number }

/** Reserves sequence numbers in SQLite and spends them in memory. After a rollback, discard the RAM blocks. */
class SequenceBlocks {
  private readonly blocks = new Map<string, Block>()

  constructor(private readonly sql: SqlStore) {
    sql.exec(
      'CREATE TABLE IF NOT EXISTS telefunc_sequence (key TEXT PRIMARY KEY, seq INTEGER NOT NULL, ts INTEGER NOT NULL) WITHOUT ROWID',
    )
  }

  next(key: string, now: number): OrderingInfo {
    let block = this.blocks.get(key)
    const previous = block?.mark ?? this.last(key)
    const mark = { seq: (previous?.seq ?? 0) + 1, timestamp: Math.max(now, previous?.timestamp ?? 0) }
    if (block === undefined || mark.seq > block.end) {
      const end = mark.seq + BLOCK_SIZE - 1
      this.sql.exec(
        'INSERT OR REPLACE INTO telefunc_sequence (key, seq, ts) VALUES (?, ?, ?)',
        key,
        end,
        mark.timestamp,
      )
      block = { mark, end }
      this.blocks.set(key, block)
    } else {
      block.mark = mark
    }
    return mark
  }

  last(key: string): OrderingInfo | null {
    const block = this.blocks.get(key)
    if (block !== undefined) return block.mark
    const row = this.sql.exec('SELECT seq, ts FROM telefunc_sequence WHERE key = ?', key).toArray()[0]
    return row === undefined ? null : { seq: integerColumn(row, 'seq'), timestamp: integerColumn(row, 'ts') }
  }

  forget(prefix: string): void {
    this.sql.exec('DELETE FROM telefunc_sequence WHERE key GLOB ?', prefix.replace(/[?*\[]/g, '[$&]') + '*')
    for (const key of this.blocks.keys()) if (key.startsWith(prefix)) this.blocks.delete(key)
  }

  reset(): void {
    this.blocks.clear()
  }
}
