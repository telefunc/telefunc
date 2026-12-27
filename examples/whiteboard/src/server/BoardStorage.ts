export { BoardStorage }

import { DurableObject } from 'cloudflare:workers'
import * as Y from 'yjs'
import { LIMITS } from '../limits'
import { starterBoard } from './starterBoard'

const WRITE_EVERY_MS = 1000

/** Keeps one board. Each board has a Durable Object of its own. */
class BoardStorage extends DurableObject {
  private readonly board = new Y.Doc()
  private bytes: number
  private isWriteDue = false

  constructor(ctx: DurableObjectState, env: Env) {
    super(ctx, env)
    const board = ctx.storage.kv.get<Uint8Array>('board') ?? starterBoard()
    this.bytes = board.length
    Y.applyUpdate(this.board, board)
  }

  load(): Uint8Array {
    return Y.encodeStateAsUpdate(this.board)
  }

  /** Returns whether the board is too full for this change, which isn't kept then. */
  save(change: Uint8Array): boolean {
    if (this.bytes + change.length > LIMITS.boardBytes) return true
    this.bytes += change.length
    Y.applyUpdate(this.board, change)
    if (!this.isWriteDue) setTimeout(() => this.write(), WRITE_EVERY_MS)
    this.isWriteDue = true
    return false
  }

  private write(): void {
    this.isWriteDue = false
    const board = this.load()
    this.bytes = board.length
    this.ctx.storage.kv.put('board', board)
    void this.ctx.storage.setAlarm(Date.now() + LIMITS.keptForMs)
  }

  /** Nobody changed the board for a long time. */
  async alarm(): Promise<void> {
    await this.ctx.storage.deleteAll()
  }
}
