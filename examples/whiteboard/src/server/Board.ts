export { Board }
export type { BoardRoom }

import { env } from 'cloudflare:workers'
import type { Room } from '@telefunc/room'
import { Doc } from '@telefunc/yjs'
import * as Y from 'yjs'
import { isNewer } from '../isNewer'
import { LIMITS } from '../limits'
import type { Person, Presence } from '../people'
import { BoardElement } from './BoardElement'

const BOARD_IS_FULL = 'This board is full, so changes aren’t kept. Start a new board from the menu.'
const TOO_MUCH_AT_ONCE = 'That’s too much at once. The others can’t see it.'
const NOT_SHARED = 'Something here can’t be shared, such as an image or a very long line.'

/** The people on a board. */
type BoardRoom = Room<{}, Person, never, Presence>

/** A board as one person has it open. Every change to its document reaches everyone who has it open. */
class Board {
  private readonly elements: Y.Map<BoardElement>
  /** The size of the document at most, as what was replaced counts too until it's measured again. */
  private bytes: number
  private isDrawing = false
  private isFull = false

  static async open(room: BoardRoom): Promise<Board> {
    const storage = env.BoardStorage.getByName(room.id)
    const doc = await Doc.open({
      room,
      name: 'board',
      load: () => storage.load(),
      save: (bytes) => storage.save(bytes),
    })
    return new Board(doc)
  }

  private constructor(readonly doc: Doc) {
    this.elements = doc.getMap('elements')
    this.bytes = sizeOf(doc)
    doc.on('update', (change) => (this.bytes += change.length))
  }

  /** Draws what's valid and new, and returns what to tell the person who drew it, if anything. */
  async draw(elements: unknown[]): Promise<string | undefined> {
    // A page waits for its last call, so only a page that isn't ours gets here
    if (this.isDrawing) return
    const bytes = JSON.stringify(elements).length
    if (bytes > LIMITS.bytesAtOnce) return TOO_MUCH_AT_ONCE
    if (!this.hasSpaceFor(bytes)) return BOARD_IS_FULL

    this.isDrawing = true
    const isAllDrawn = this.write(elements)
    await sleep(Math.max(LIMITS.drawEveryMs, (bytes / LIMITS.bytesPerSecond) * 1000))
    this.isDrawing = false
    if (!isAllDrawn) return NOT_SHARED
  }

  private hasSpaceFor(bytes: number): boolean {
    if (this.isFull) return false
    if (this.bytes + bytes > LIMITS.boardBytes) this.bytes = sizeOf(this.doc)
    this.isFull = this.bytes + bytes > LIMITS.boardBytes
    return !this.isFull
  }

  private write(elements: unknown[]): boolean {
    let isAllDrawn = true
    this.doc.transact(() => {
      for (const element of elements) {
        const { success, data } = BoardElement.safeParse(element)
        if (!success) isAllDrawn = false
        else if (isNewer(data, this.elements.get(data.id))) this.elements.set(data.id, data)
      }
    })
    return isAllDrawn
  }
}

function sizeOf(doc: Y.Doc): number {
  return Y.encodeStateAsUpdate(doc).length
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms))
}
