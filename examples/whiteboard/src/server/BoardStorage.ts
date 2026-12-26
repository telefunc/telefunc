export { BoardStorage }

import { DurableObject } from 'cloudflare:workers'
import * as Y from 'yjs'
import { LIMITS } from '../limits'
import { starterBoard } from './starterBoard'

/** Keeps one board. Each board has a Durable Object of its own. */
class BoardStorage extends DurableObject {
  async load(): Promise<Uint8Array> {
    const saved = await this.ctx.storage.get<Uint8Array>('board')
    return saved ?? starterBoard()
  }

  async save(change: Uint8Array): Promise<void> {
    const doc = new Y.Doc()
    Y.applyUpdate(doc, await this.load())
    Y.applyUpdate(doc, change)
    const board = Y.encodeStateAsUpdate(doc)
    if (board.length > LIMITS.boardBytes) return

    await this.ctx.storage.put('board', board)
    await this.ctx.storage.setAlarm(Date.now() + LIMITS.keptForMs)
  }

  /** Nobody changed the board for a long time. */
  async alarm(): Promise<void> {
    await this.ctx.storage.deleteAll()
  }
}
