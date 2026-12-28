export { DocLife, NOTHING }

import { openLife, type CellMutation, type Life, type StoredCells } from '@telefunc/room/__internal/server'
import { raceTimeout } from 'telefunc/__internal'

// What the servers share of a doc from its first opening until nobody has it open: each server that has it open,
// whether it was closed, which server saves, and the edits that aren't saved yet. Each is a cell of the doc's life.

const HOLDER_PREFIX = 'holder:'
const EDIT_PREFIX = 'edit:'
/** Set by `Doc.close()`: from then on, no server opens the doc, keeps an edit or begins to save. */
const CLOSED = 'closed'
/** The server that is saving. It lapses where that server is gone. */
const SAVER = 'saver'
/** The server that saved last. Until it lapses, no other server saves. */
const SAVED_BY = 'saved-by'

const SAVE_AT_MOST_MS = 30_000
const SAVER_LAPSES_MS = SAVE_AT_MOST_MS + 5_000
const SAVES_APART_MS = 2_000
const LOOK_AGAIN_MS = 100

/** An update that changes nothing. */
const NOTHING = new Uint8Array([0, 0])

/** `busy`: another server is saving, or just did. `over`: the life is over, or about to be. */
type SaveOutcome = 'saved' | 'busy' | 'over'

/** One server's part in the life of a doc. */
class DocLife {
  private keptEdits = 0
  /** Whether the app may be about to delete what `load` returned, as the doc was closed just before. */
  mayBeDeleted: boolean

  private constructor(
    private readonly life: Life,
    private readonly server: string,
    /** The edits that weren't saved as this server opened the doc. */
    readonly unsaved: Uint8Array[],
  ) {
    this.mayBeDeleted = life.followsClose
  }

  /** `null` where the doc is being closed. Load it after this: what a save dropped from `unsaved` is then in the app's
   *  store. */
  static async open(id: string): Promise<DocLife | null> {
    for (;;) {
      const life = await openLife(id)
      const found = await life.read({ prefix: '' })
      if (!found) continue
      if (found.cells.has(CLOSED)) {
        // The server that closes it may be gone
        await DocLife.endOnceSaved(life)
        return null
      }
      const server = crypto.randomUUID()
      const held = await life.exchange({
        expect: [absent(CLOSED)],
        mutations: [{ key: HOLDER_PREFIX + server, bytes: new Uint8Array() }],
      })
      if (held === 'committed') return new DocLife(life, server, [...editsOf(found).values()])
    }
  }

  /** From here on, nobody opens or saves the doc. `endOnceSaved()` then ends its life. */
  static async close(id: string): Promise<Life> {
    for (;;) {
      const life = await openLife(id)
      const mutations = [{ key: CLOSED, bytes: new Uint8Array() }]
      if ((await life.exchange({ expect: [], mutations })) === 'committed') return life
    }
  }

  /** Waits for the save under way, then ends the life of a closed doc. */
  static async endOnceSaved(life: Life): Promise<void> {
    for (;;) {
      const found = await life.read({ keys: [SAVER] })
      if (!found) return
      if (!isLive(found, SAVER)) return await life.end({ isClosed: true })
      await new Promise((resolve) => setTimeout(resolve, LOOK_AGAIN_MS))
    }
  }

  /** Whether a life that is over was ended by `Doc.close()`. Else the store lost it. */
  async wasClosed(): Promise<boolean> {
    const found = await this.life.read({ keys: [CLOSED] })
    if (found) return true
    return await this.life.wasClosed()
  }

  /** Keeps an edit until it is saved. False once the life is over. */
  async keep(edit: Uint8Array): Promise<boolean> {
    const key = `${EDIT_PREFIX}${this.server}:${this.keptEdits++}`
    const kept = await this.life.exchange({ expect: [absent(CLOSED)], mutations: [{ key, bytes: edit }] })
    return kept === 'committed'
  }

  /** Calls `write` with the edits that aren't saved, if there are any and no other server saves. `onLate` gets a write
   *  that took too long, and may still end. */
  async save(
    write: (unsaved: Uint8Array[]) => Promise<void>,
    onLate: (writing: Promise<void>) => void,
  ): Promise<SaveOutcome> {
    const found = await this.life.read({ prefix: '' })
    if (!found || found.cells.has(CLOSED)) return 'over'
    const edits = editsOf(found)
    if (edits.size === 0) return 'saved'
    if (isLive(found, SAVER)) return 'busy'
    if (isLive(found, SAVED_BY) && textOf(found, SAVED_BY) !== this.server) return 'busy'
    const claimed = await this.life.exchange({
      expect: [absent(CLOSED), unchanged(found, SAVER)],
      mutations: [{ key: SAVER, bytes: bytesOf(this.server), lapsesInMs: SAVER_LAPSES_MS }],
    })
    if (claimed !== 'committed') return 'busy'
    const writing = write([...edits.values()])
    try {
      // No server saves or closes the doc meanwhile, so one that hangs would block them all
      await raceTimeout(writing, SAVE_AT_MOST_MS, () => {
        onLate(writing)
        throw new Error('[@telefunc/yjs] Doc.open() save took over 30 seconds, so it runs again')
      })
    } catch (error) {
      await this.endSave([])
      throw error
    }
    const savedBy = { key: SAVED_BY, bytes: bytesOf(this.server), lapsesInMs: SAVES_APART_MS }
    return await this.endSave([savedBy, ...[...edits.keys()].map(deleted)])
  }

  private async endSave(changes: CellMutation[]): Promise<SaveOutcome> {
    for (;;) {
      const found = await this.life.read({ keys: [SAVER] })
      if (!found) return 'over'
      if (textOf(found, SAVER) !== this.server) {
        // This server was away for so long that another one saved, whose newer bytes this save may have replaced
        await this.keep(NOTHING)
        return 'busy'
      }
      const ended = await this.life.exchange({
        expect: [unchanged(found, SAVER)],
        mutations: [deleted(SAVER), ...changes],
      })
      if (ended === 'committed') return 'saved'
    }
  }

  /** This server no longer has the doc open. The last one to leave ends the life. */
  async leave(): Promise<void> {
    const own = HOLDER_PREFIX + this.server
    for (;;) {
      const found = await this.life.read({ prefix: '' })
      if (!found || found.cells.has(CLOSED)) return
      const others = [...found.cells.keys()].filter((key) => key.startsWith(HOLDER_PREFIX) && key !== own)
      if (others.length === 0 && editsOf(found).size === 0) return await this.life.end({ isClosed: false })
      const left = await this.life.exchange({
        // Where they leave at the same time, this server may be the last
        expect: others.map((key) => unchanged(found, key)),
        mutations: [deleted(own)],
      })
      if (left === 'committed') return
    }
  }
}

function editsOf({ cells }: StoredCells): Map<string, Uint8Array> {
  return new Map([...cells].filter(([key]) => key.startsWith(EDIT_PREFIX)))
}

function isLive({ cells, lapsed }: StoredCells, key: string): boolean {
  return cells.has(key) && !lapsed.has(key)
}

function textOf({ cells }: StoredCells, key: string): string {
  return new TextDecoder().decode(cells.get(key))
}

function bytesOf(text: string): Uint8Array {
  return new TextEncoder().encode(text)
}

function deleted(key: string): CellMutation {
  return { key, bytes: null }
}

function absent(key: string) {
  return { key, version: null }
}

function unchanged({ versions }: StoredCells, key: string) {
  return { key, version: versions.get(key) ?? null }
}
