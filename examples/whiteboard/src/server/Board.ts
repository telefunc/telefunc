export { Board }

import { env } from 'cloudflare:workers'
import * as Y from 'yjs'
import { isNewer } from '../isNewer'
import { LIMITS } from '../limits'
import { BoardElement } from './BoardElement'
import type { BoardStorage } from './BoardStorage'

const SAVE_EVERY_MS = 100
const BOARD_IS_FULL = 'This board is full, so changes aren’t kept. Start a new board from the menu.'

/** A board as one person has it open. Every change to its document reaches everyone who has it open. */
class Board {
  private readonly elements: Y.Map<BoardElement>
  private unsaved: Uint8Array[] = []
  private isSaving = false
  private isDrawing = false
  private isFull = false

  static async open(boardId: string): Promise<Board> {
    const storage = env.BoardStorage.getByName(boardId)
    const doc = new Y.Doc({ guid: boardId })
    Y.applyUpdate(doc, await storage.load())
    return new Board(doc, storage)
  }

  private constructor(
    readonly doc: Y.Doc,
    private readonly storage: DurableObjectStub<BoardStorage>,
  ) {
    this.elements = doc.getMap('elements')
    doc.on('update', (change, origin) => {
      if (origin === this) this.save(change).catch(console.error)
    })
  }

  /** Draws what's valid and new, and returns what to tell the person who drew it, if anything. */
  async draw(elements: unknown[]): Promise<string | undefined> {
    // A page waits for its last call, so only a page that isn't ours gets here
    if (this.isDrawing) return
    if (this.isFull) return BOARD_IS_FULL
    const bytes = JSON.stringify(elements).length
    if (bytes > LIMITS.bytesAtOnce) return 'That’s too much at once. The others can’t see it.'

    this.isDrawing = true
    const isAllDrawn = this.write(elements)
    await sleep(Math.max(LIMITS.drawEveryMs, (bytes / LIMITS.bytesPerSecond) * 1000))
    this.isDrawing = false
    if (this.isFull) return BOARD_IS_FULL
    if (!isAllDrawn) return 'Something here can’t be shared, such as an image or a very long line.'
  }

  private write(elements: unknown[]): boolean {
    let isAllDrawn = true
    this.doc.transact(() => {
      for (const element of elements) {
        const { success, data } = BoardElement.safeParse(element)
        if (!success) isAllDrawn = false
        else if (isNewer(data, this.elements.get(data.id))) this.elements.set(data.id, data)
      }
    }, this)
    return isAllDrawn
  }

  /** Saves at once, so that whoever opens the board next gets the change. What comes meanwhile is saved together. */
  private async save(change: Uint8Array): Promise<void> {
    this.unsaved.push(change)
    if (this.isSaving) return
    this.isSaving = true
    try {
      while (this.unsaved.length > 0) {
        const { length } = this.unsaved
        const [isFull] = await Promise.all([this.storage.save(Y.mergeUpdates(this.unsaved)), sleep(SAVE_EVERY_MS)])
        // Not before: if it fails, the next change saves these too
        this.unsaved.splice(0, length)
        this.isFull = isFull
      }
    } finally {
      this.isSaving = false
    }
  }
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms))
}
