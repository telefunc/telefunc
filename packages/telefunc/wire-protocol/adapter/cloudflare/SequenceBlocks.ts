export { SequenceBlocks }

import type { OrderingInfo } from '../../backend/driverOrdering.js'
import { integerColumn, type SqlStore } from './sqlStorage.js'

const BLOCK_SIZE = 65_536
/** SQLite GLOB metacharacters, escaped before a prefix deletion. */
const GLOB_SPECIAL_CHARS = /[?*\[]/g
type Block = { mark: OrderingInfo; end: number }

/** Reserves sequence numbers in SQLite and spends them in memory. Transactions can undo their in-memory changes. */
class SequenceBlocks {
  private readonly blocks = new Map<string, Block>()

  constructor(private readonly sql: SqlStore) {
    sql.exec(
      'CREATE TABLE IF NOT EXISTS telefunc_sequence (key TEXT PRIMARY KEY, seq INTEGER NOT NULL, ts INTEGER NOT NULL) WITHOUT ROWID',
    )
  }

  next(key: string, now: number, undo?: (() => void)[], blockSize = BLOCK_SIZE): OrderingInfo {
    const block = this.blocks.get(key)
    this.remember(key, block, undo)
    const previous = block?.mark ?? this.last(key)
    const mark = { seq: (previous?.seq ?? 0) + 1, timestamp: Math.max(now, previous?.timestamp ?? 0) }
    if (block === undefined || mark.seq > block.end) {
      const end = mark.seq + blockSize - 1
      this.sql.exec(
        'INSERT OR REPLACE INTO telefunc_sequence (key, seq, ts) VALUES (?, ?, ?)',
        key,
        end,
        mark.timestamp,
      )
      this.blocks.set(key, { mark, end })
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

  forget(prefix: string, undo?: (() => void)[]): void {
    this.sql.exec('DELETE FROM telefunc_sequence WHERE key GLOB ?', prefix.replace(GLOB_SPECIAL_CHARS, '[$&]') + '*')
    for (const [key, block] of this.blocks) {
      if (key.startsWith(prefix) === false) continue
      this.remember(key, block, undo)
      this.blocks.delete(key)
    }
  }

  private remember(key: string, block: Block | undefined, undo?: (() => void)[]): void {
    if (undo === undefined) return
    const previous = block && { ...block }
    undo.push(() => {
      if (previous === undefined) this.blocks.delete(key)
      else this.blocks.set(key, previous)
    })
  }
}
