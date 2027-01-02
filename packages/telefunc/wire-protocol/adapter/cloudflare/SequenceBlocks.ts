export { SequenceBlocks }

import { nextOrdering, type OrderingInfo } from '../../backend/driverOrdering.js'
import { integerColumn, type SqlStore } from './sqlStorage.js'

const BLOCK_SIZE = 65_536
type Block = { mark: OrderingInfo; end: number }
type NextOptions = {
  undo?: (() => void)[]
  blockSize?: number
  /** The key's last ordering before this object slept, where it is known. */
  lastAwake?: OrderingInfo
}

/** Reserves sequence numbers in SQLite and spends them in memory. Transactions can undo
 *  their in-memory changes. */
class SequenceBlocks {
  private readonly blocks = new Map<string, Block>()

  constructor(private readonly sql: SqlStore) {
    sql.exec(
      'CREATE TABLE IF NOT EXISTS telefunc_sequence ' +
        '(key TEXT PRIMARY KEY, seq INTEGER NOT NULL, ts INTEGER NOT NULL) WITHOUT ROWID',
    )
  }

  next(key: string, now: number, { undo, blockSize = BLOCK_SIZE, lastAwake }: NextOptions = {}): OrderingInfo {
    const block = this.blocks.get(key)
    this.remember(key, block, undo)
    const mark = nextOrdering(block?.mark ?? lastAwake ?? this.last(key), now)
    if (block === undefined || mark.seq > block.end) {
      const end = mark.seq + blockSize - 1
      this.sql.exec(
        'INSERT INTO telefunc_sequence (key, seq, ts) VALUES (?, ?, ?) ' +
          'ON CONFLICT (key) DO UPDATE SET seq = excluded.seq, ts = excluded.ts',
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
    const query = 'SELECT seq, ts FROM telefunc_sequence WHERE key = ?'
    const row = this.sql.exec(query, key).toArray()[0]
    if (row === undefined) return null
    return { seq: integerColumn(row, 'seq'), timestamp: integerColumn(row, 'ts') }
  }

  forget(prefix: string, undo: (() => void)[]): void {
    this.sql.exec('DELETE FROM telefunc_sequence WHERE key GLOB ?', prefix + '*')
    for (const [key, block] of this.blocks) {
      if (!key.startsWith(prefix)) continue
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
