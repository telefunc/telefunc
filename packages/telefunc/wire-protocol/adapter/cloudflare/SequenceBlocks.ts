export { SequenceBlocks }

import { nextOrdering, type OrderingInfo } from '../../backend/driverOrdering.js'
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

  next(
    key: string,
    now: number,
    { undo, blockSize = BLOCK_SIZE }: { undo?: (() => void)[]; blockSize?: number } = {},
  ): OrderingInfo {
    const block = this.blocks.get(key)
    this.remember(key, block, undo)
    const mark = nextOrdering(block?.mark ?? this.last(key), now)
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
      // A restart resumes from the stored time, so it has to keep up for receipts not to go back in time.
      if (mark.timestamp !== block.mark.timestamp) {
        this.sql.exec('UPDATE telefunc_sequence SET ts = ? WHERE key = ?', mark.timestamp, key)
      }
      block.mark = mark
    }
    return mark
  }

  /** The next `seq` of `key`, which carries no time: it writes only when it starts a block. */
  nextVersion(key: string, undo?: (() => void)[]): number {
    return this.next(key, 0, { undo }).seq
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
