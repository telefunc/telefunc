export { BoardStorage }

import { DurableObject } from 'cloudflare:workers'
import { LIMITS } from '../limits'
import { starterBoard } from './starterBoard'

/** Keeps one board. Each board has a Durable Object of its own. */
class BoardStorage extends DurableObject {
  load(): Uint8Array {
    return this.ctx.storage.kv.get<Uint8Array>('board') ?? starterBoard()
  }

  async save(board: Uint8Array): Promise<void> {
    this.ctx.storage.kv.put('board', board)
    await this.ctx.storage.setAlarm(Date.now() + LIMITS.keptForMs)
  }

  /** Nobody changed the board for a long time. */
  async alarm(): Promise<void> {
    await this.ctx.storage.deleteAll()
  }
}
