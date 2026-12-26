export { Board }

import { env } from 'cloudflare:workers'
import * as Y from 'yjs'
import { isNewer } from '../isNewer'
import { LIMITS } from '../limits'
import { BoardElement } from './BoardElement'
import type { BoardStorage } from './BoardStorage'

const SAVE_EVERY_MS = 1000

/** A board as one person has it open. Every change to its document reaches everyone who has it open. */
class Board {
  private readonly elements: Y.Map<BoardElement>
  private unsaved: Uint8Array[] = []
  private isDrawing = false
  private isFull: boolean | undefined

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
      if (origin === this) this.saveSoon(change)
    })
  }

  /** Draws what's valid and new, and returns what to tell the person who drew it, if anything. */
  async draw(elements: unknown[]): Promise<string | undefined> {
    // A page waits for its last call, so only a page that isn't ours gets here
    if (this.isDrawing) return
    this.isFull ??= this.isOverLimit()
    if (this.isFull) return 'This board is full, so changes aren’t kept. Start a new board from the menu.'
    const bytes = JSON.stringify(elements).length
    if (bytes > LIMITS.bytesAtOnce) return 'That’s too much at once. The others can’t see it.'

    this.isDrawing = true
    const isAllDrawn = this.write(elements)
    await sleep(Math.max(LIMITS.drawEveryMs, (bytes / LIMITS.bytesPerSecond) * 1000))
    this.isDrawing = false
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

  private saveSoon(change: Uint8Array): void {
    this.unsaved.push(change)
    if (this.unsaved.length > 1) return
    setTimeout(async () => {
      const changes = Y.mergeUpdates(this.unsaved)
      this.unsaved = []
      this.isFull = this.isOverLimit()
      await this.storage.save(changes)
    }, SAVE_EVERY_MS)
  }

  private isOverLimit(): boolean {
    return Y.encodeStateAsUpdate(this.doc).length > LIMITS.boardBytes
  }
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms))
}
